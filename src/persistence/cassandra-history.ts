import { randomUUID } from 'node:crypto';
import { parseCassandraUuid } from './cassandra-shared.js';
import { types } from 'cassandra-driver';
import { temporal } from '../temporal-proto.js';
import { cassandraInt64, type CassandraConnection, type CassandraStatement } from './cassandra.js';

interface CassandraProtoMessageType {
  encode(value: unknown): { finish(): Uint8Array };
  decode(value: Uint8Array): unknown;
}

interface CassandraProtoRoot {
  addJSON(value: Record<string, unknown>): unknown;
  lookupType(name: string): CassandraProtoMessageType;
  resolveAll(): unknown;
}

const persistenceProtoRoot = temporal as unknown as CassandraProtoRoot;
persistenceProtoRoot.addJSON({
  server: {
    nested: {
      api: {
        nested: {
          persistence: {
            nested: {
              v1: {
                nested: {
                  HistoryBranch: {
                    fields: {
                      treeId: { type: 'string', id: 1, protoName: 'tree_id' },
                      branchId: { type: 'string', id: 2, protoName: 'branch_id' },
                      ancestors: {
                        rule: 'repeated',
                        type: 'temporal.server.api.persistence.v1.HistoryBranchRange',
                        id: 3,
                      },
                    },
                  },
                  HistoryBranchRange: {
                    fields: {
                      branchId: { type: 'string', id: 1, protoName: 'branch_id' },
                      beginNodeId: { type: 'int64', id: 2, protoName: 'begin_node_id' },
                      endNodeId: { type: 'int64', id: 3, protoName: 'end_node_id' },
                    },
                  },
                  HistoryTreeInfo: {
                    fields: {
                      branchInfo: {
                        type: 'temporal.server.api.persistence.v1.HistoryBranch',
                        id: 1,
                        protoName: 'branch_info',
                      },
                      forkTime: { type: 'google.protobuf.Timestamp', id: 2, protoName: 'fork_time' },
                      info: { type: 'string', id: 3 },
                      branchToken: { type: 'bytes', id: 4, protoName: 'branch_token' },
                    },
                  },
                },
              },
            },
          },
        },
      },
    },
  },
});
persistenceProtoRoot.resolveAll();
const HistoryBranchProto = persistenceProtoRoot.lookupType('server.api.persistence.v1.HistoryBranch');
const HistoryTreeInfoProto = persistenceProtoRoot.lookupType('server.api.persistence.v1.HistoryTreeInfo');

const INSERT_HISTORY_NODE = `INSERT INTO history_node(
    tree_id, branch_id, node_id, prev_txn_id, txn_id, data, data_encoding
  ) VALUES (?, ?, ?, ?, ?, ?, ?)`;

const INSERT_HISTORY_NODE_IF_ABSENT = `${INSERT_HISTORY_NODE} IF NOT EXISTS`;

const READ_HISTORY_NODE_VERSION = `SELECT node_id, prev_txn_id, txn_id, data, data_encoding FROM history_node
  WHERE tree_id = ? AND branch_id = ? AND node_id = ? AND txn_id = ?`;

const READ_HISTORY_NODES = `SELECT node_id, prev_txn_id, txn_id, data, data_encoding FROM history_node
  WHERE tree_id = ? AND branch_id = ? AND node_id >= ? AND node_id < ?`;

const READ_HISTORY_NODES_REVERSE = `${READ_HISTORY_NODES} ORDER BY branch_id DESC, node_id DESC`;

const READ_HISTORY_NODE_METADATA = `SELECT node_id, prev_txn_id, txn_id FROM history_node
  WHERE tree_id = ? AND branch_id = ? AND node_id >= ? AND node_id < ?`;

const READ_HISTORY_NODE_METADATA_REVERSE = `${READ_HISTORY_NODE_METADATA} ORDER BY branch_id DESC, node_id DESC`;

const READ_HISTORY_NODE_VERSIONS = `SELECT node_id, prev_txn_id, txn_id, data, data_encoding FROM history_node
  WHERE tree_id = ? AND branch_id = ? AND node_id = ?`;

const INSERT_HISTORY_BRANCH = `INSERT INTO history_tree(tree_id, branch_id, branch, branch_encoding)
  VALUES (?, ?, ?, ?) IF NOT EXISTS`;

const GET_HISTORY_BRANCH = `SELECT branch_id, branch, branch_encoding FROM history_tree
  WHERE tree_id = ? AND branch_id = ?`;

const LIST_HISTORY_BRANCHES = `SELECT branch_id, branch, branch_encoding FROM history_tree WHERE tree_id = ?`;

const SCAN_HISTORY_BRANCHES = `SELECT tree_id, branch_id, branch, branch_encoding FROM history_tree`;

const DELETE_HISTORY_NODE = `DELETE FROM history_node
  WHERE tree_id = ? AND branch_id = ? AND node_id = ? AND txn_id = ?`;

const DELETE_HISTORY_NODE_RANGE = `DELETE FROM history_node WHERE tree_id = ? AND branch_id = ? AND node_id >= ?`;

const DELETE_HISTORY_BRANCH = `DELETE FROM history_tree WHERE tree_id = ? AND branch_id = ?`;

const DELETE_HISTORY_TREE_BRANCHES = `DELETE FROM history_tree WHERE tree_id = ?`;

const DELETE_HISTORY_TREE_NODES = `DELETE FROM history_node WHERE tree_id = ?`;

const proto3Encoding = 'proto3';
const History = temporal.api.history.v1.History;
const HistoryEvent = temporal.api.history.v1.HistoryEvent;

export interface CassandraHistoryNodeInput {
  treeId: string;
  branchId: string;
  nodeId: bigint;
  previousTransactionId: bigint;
  transactionId: bigint;
  events: Uint8Array[];
}

export interface CassandraHistoryNode extends Omit<CassandraHistoryNodeInput, 'events'> {
  events: Uint8Array[];
  data: Uint8Array;
  encoding: string;
}

export interface CassandraRawHistoryNode extends Omit<CassandraHistoryNodeInput, 'events'> {
  data: Uint8Array;
  encoding: string;
}

export type CassandraHistoryNodeMetadata = Omit<CassandraHistoryNodeInput, 'events'>;

export interface CassandraHistoryNodeQuery {
  treeId: string;
  branchId: string;
  minimumNodeId: bigint;
  maximumNodeId: bigint;
  pageSize: number;
  nextPageToken?: string;
  reverseOrder?: boolean;
}

export interface CassandraHistoryBranchQuery {
  branchToken: Uint8Array;
  minimumNodeId: bigint;
  maximumNodeId: bigint;
  pageSize: number;
  nextPageToken?: string;
  reverseOrder?: boolean;
}

export interface CassandraHistoryNodePage {
  nodes: CassandraHistoryNode[];
  nextPageToken?: string;
}

export interface CassandraRawHistoryNodePage {
  nodes: CassandraRawHistoryNode[];
  nextPageToken?: string;
}

export interface CassandraHistoryNodeMetadataPage {
  nodes: CassandraHistoryNodeMetadata[];
  nextPageToken?: string;
}

interface CassandraHistoryBranchCursor {
  version: 1;
  treeId: string;
  branchId: string;
  minimumNodeId: string;
  maximumNodeId: string;
  pageSize: number;
  reverseOrder: boolean;
  rangeIndex: number;
  nextNodeId: string;
}

interface CassandraHistoryNodeRange {
  branchId: string;
  minimumNodeId: bigint;
  maximumNodeId: bigint;
}

export interface CassandraHistoryBranch {
  treeId: string;
  branchId: string;
  data: Uint8Array;
  encoding: string;
}

export interface CassandraHistoryBranchPage {
  branches: CassandraHistoryBranch[];
  nextPageToken?: string;
}

export interface CassandraHistoryBranchRange {
  branchId: string;
  beginNodeId: bigint;
}

export interface CassandraHistoryBranchAncestor extends CassandraHistoryBranchRange {
  endNodeId: bigint;
}

export interface CassandraHistoryBranchInfo {
  treeId: string;
  branchId: string;
  ancestors: CassandraHistoryBranchAncestor[];
}

export interface CassandraEncodedHistoryBranch {
  branch: CassandraHistoryBranch;
  branchToken: Uint8Array;
}

export interface CassandraHistoryBranchOptions {
  branchId?: string;
  ancestors?: readonly CassandraHistoryBranchAncestor[];
  forkTime?: { seconds: bigint; nanos: number };
  info?: string;
}

interface CassandraPreparedHistoryBranchFirstNode {
  encoded: CassandraEncodedHistoryBranch;
  nodeInput: CassandraHistoryNodeInput;
  expectedNode: ReturnType<typeof validateNode>;
}

function uuid(value: string, field: string): types.Uuid {
  return parseCassandraUuid(value, `Cassandra History ${field} must be a UUID`);
}

function validateHistoryBranchAncestors(
  branchId: string,
  ancestors: readonly CassandraHistoryBranchAncestor[],
): void {
  const branchIds = new Set([branchId]);
  let previousEndNodeId: bigint | undefined;
  for (const [index, ancestor] of ancestors.entries()) {
    const ancestorBranchId = uuid(ancestor.branchId, `ancestor ${index} branch ID`).toString();
    if (branchIds.has(ancestorBranchId)) {
      throw new TypeError(`Cassandra History branch token repeats branch ${ancestorBranchId} in its ancestry`);
    }
    if (previousEndNodeId !== undefined && ancestor.beginNodeId < previousEndNodeId) {
      throw new RangeError('Cassandra History branch ancestry contains overlapping node ranges');
    }
    branchIds.add(ancestorBranchId);
    previousEndNodeId = ancestor.endNodeId;
  }
}

export function decodeCassandraHistoryBranchToken(token: Uint8Array): CassandraHistoryBranchInfo {
  if (!(token instanceof Uint8Array) || token.byteLength === 0) {
    throw new TypeError('Cassandra History branch token must contain protobuf bytes');
  }
  const decoded = HistoryBranchProto.decode(token) as Record<string, unknown>;
  if (typeof decoded.treeId !== 'string' || typeof decoded.branchId !== 'string') {
    throw new TypeError('Cassandra History branch token must include tree and branch UUIDs');
  }
  const treeId = uuid(decoded.treeId, 'tree ID').toString();
  const branchId = uuid(decoded.branchId, 'branch ID').toString();
  const ancestorsValue = decoded.ancestors ?? [];
  if (!Array.isArray(ancestorsValue)) {
    throw new TypeError('Cassandra History branch token ancestors must be a list');
  }
  const ancestors = ancestorsValue.map((value, index): CassandraHistoryBranchAncestor => {
    if (!value || typeof value !== 'object') {
      throw new TypeError(`Cassandra History branch token ancestor ${index} is invalid`);
    }
    const ancestor = value as Record<string, unknown>;
    if (typeof ancestor.branchId !== 'string') {
      throw new TypeError(`Cassandra History branch token ancestor ${index} requires a branch UUID`);
    }
    const beginNodeId = cassandraInt64(ancestor.beginNodeId, `ancestor ${index} begin node ID`);
    const endNodeId = cassandraInt64(ancestor.endNodeId, `ancestor ${index} end node ID`);
    if (beginNodeId < 1n || endNodeId <= beginNodeId) {
      throw new RangeError(`Cassandra History branch token ancestor ${index} has an invalid node range`);
    }
    const ancestorBranchId = uuid(ancestor.branchId, `ancestor ${index} branch ID`).toString();
    return {
      branchId: ancestorBranchId,
      beginNodeId,
      endNodeId,
    };
  });
  validateHistoryBranchAncestors(branchId, ancestors);
  return {
    treeId,
    branchId,
    ancestors,
  };
}

export function createCassandraHistoryBranch(
  treeId: string,
  options: CassandraHistoryBranchOptions = {},
): CassandraEncodedHistoryBranch {
  const normalizedTreeId = uuid(treeId, 'tree ID').toString();
  const branchId = uuid(options.branchId ?? randomUUID(), 'branch ID').toString();
  const ancestors = (options.ancestors ?? []).map(ancestor => {
    const beginNodeId = cassandraInt64(ancestor.beginNodeId, 'ancestor begin node ID');
    const endNodeId = cassandraInt64(ancestor.endNodeId, 'ancestor end node ID');
    if (beginNodeId < 1n || endNodeId <= beginNodeId) {
      throw new RangeError('Cassandra History branch ancestor range must begin above zero and have a positive length');
    }
    return {
      branchId: uuid(ancestor.branchId, 'ancestor branch ID').toString(),
      beginNodeId: beginNodeId.toString(),
      endNodeId: endNodeId.toString(),
    };
  });
  validateHistoryBranchAncestors(branchId, ancestors.map(ancestor => ({
    branchId: ancestor.branchId,
    beginNodeId: BigInt(ancestor.beginNodeId),
    endNodeId: BigInt(ancestor.endNodeId),
  })));
  const forkTimeInput = options.forkTime;
  const forkTime = forkTimeInput
    ? (() => {
      const seconds = cassandraInt64(forkTimeInput.seconds, 'branch fork time seconds');
      const nanos = forkTimeInput.nanos;
      if (seconds < -62_135_596_800n || seconds > 253_402_300_799n ||
        !Number.isInteger(nanos) || nanos < 0 || nanos >= 1_000_000_000) {
        throw new RangeError('Cassandra History branch fork time must be a valid protobuf Timestamp');
      }
      return { seconds: seconds.toString(), nanos };
    })()
    : undefined;
  const branchInfo = { treeId: normalizedTreeId, branchId, ancestors };
  const branchToken = HistoryBranchProto.encode(branchInfo).finish();
  const treeInfo = HistoryTreeInfoProto.encode({
    branchInfo,
    ...(forkTime ? { forkTime } : {}),
    info: options.info ?? '',
  }).finish();
  return {
    branch: { treeId: normalizedTreeId, branchId, data: treeInfo, encoding: proto3Encoding },
    branchToken,
  };
}

function encodeEvents(events: Uint8Array[]): Uint8Array {
  if (events.length === 0) throw new Error('A Cassandra History node must contain at least one event');
  const decoded = events.map(event => HistoryEvent.decode(event));
  return History.encode({ events: decoded }).finish();
}

function decodeEvents(data: Uint8Array): Uint8Array[] {
  const history = History.decode(data);
  return history.events.map(event => HistoryEvent.encode(event).finish());
}

function validateNode(input: CassandraHistoryNodeInput): {
  treeId: types.Uuid;
  branchId: types.Uuid;
  nodeId: bigint;
  previousTransactionId: bigint;
  transactionId: bigint;
  data: Uint8Array;
} {
  if (input.events.length === 0) throw new Error('A Cassandra History node must contain at least one event');
  const nodeId = cassandraInt64(input.nodeId, 'node ID');
  const previousTransactionId = cassandraInt64(input.previousTransactionId, 'previous transaction ID');
  const transactionId = cassandraInt64(input.transactionId, 'transaction ID');
  if (nodeId < 1n || transactionId < 0n || previousTransactionId < 0n) {
    throw new RangeError('Cassandra History node IDs must be positive and transaction IDs must be non-negative');
  }
  const firstEvent = HistoryEvent.decode(input.events[0] ?? new Uint8Array());
  if (cassandraInt64(firstEvent.eventId, 'first event ID') !== nodeId) {
    throw new Error(`Cassandra History node ${nodeId} must start with event ${nodeId}`);
  }
  for (let index = 1; index < input.events.length; index++) {
    const event = HistoryEvent.decode(input.events[index]!);
    if (cassandraInt64(event.eventId, 'event ID') !== nodeId + BigInt(index)) {
      throw new Error(`Cassandra History node ${nodeId} events must have consecutive event IDs`);
    }
  }
  return {
    treeId: uuid(input.treeId, 'tree ID'),
    branchId: uuid(input.branchId, 'branch ID'),
    nodeId,
    previousTransactionId,
    transactionId,
    data: encodeEvents(input.events),
  };
}

function prepareHistoryBranchFirstNode(
  input: Omit<CassandraHistoryNodeInput, 'branchId'>,
  options: CassandraHistoryBranchOptions,
): CassandraPreparedHistoryBranchFirstNode {
  const expectedFirstNodeId = options.ancestors?.at(-1)?.endNodeId ?? 1n;
  if (cassandraInt64(input.nodeId, 'first node ID') !== cassandraInt64(expectedFirstNodeId, 'branch first node ID')) {
    throw new RangeError('Cassandra History branch first node must begin at its inherited range boundary');
  }
  const encoded = createCassandraHistoryBranch(input.treeId, options);
  const nodeInput = { ...input, branchId: encoded.branch.branchId };
  return { encoded, nodeInput, expectedNode: validateNode(nodeInput) };
}

function branchRecord(row: Record<string, unknown> | undefined, treeId: string): CassandraHistoryBranch | undefined {
  if (!row) return undefined;
  const data = row.branch;
  const encoding = row.branch_encoding;
  if (!(data instanceof Uint8Array) || typeof encoding !== 'string') {
    throw new TypeError(`Cassandra History branch ${String(row.branch_id)} has invalid serialized data`);
  }
  return {
    treeId,
    branchId: String(row.branch_id),
    data: Uint8Array.from(data),
    encoding,
  };
}

function rawHistoryNode(row: Record<string, unknown>, treeId: string, branchId: string): CassandraRawHistoryNode {
  const data = row.data;
  const encoding = row.data_encoding;
  if (!(data instanceof Uint8Array) || typeof encoding !== 'string') {
    throw new TypeError(`Cassandra History node ${String(row.node_id)} has invalid serialized data`);
  }
  const bytes = Uint8Array.from(data);
  return {
    treeId,
    branchId,
    nodeId: cassandraInt64(row.node_id, 'node ID'),
    previousTransactionId: cassandraInt64(row.prev_txn_id, 'previous transaction ID'),
    transactionId: cassandraInt64(row.txn_id, 'transaction ID'),
    data: bytes,
    encoding,
  };
}

function historyNode(node: CassandraRawHistoryNode): CassandraHistoryNode {
  if (node.encoding !== proto3Encoding) {
    throw new Error(`Cassandra History node encoding ${node.encoding} is not supported`);
  }
  return { ...node, events: decodeEvents(node.data), data: Uint8Array.from(node.data) };
}

function sameBranchInfo(left: CassandraHistoryBranchInfo, right: CassandraHistoryBranchInfo): boolean {
  return left.treeId === right.treeId && left.branchId === right.branchId &&
    left.ancestors.length === right.ancestors.length && left.ancestors.every((ancestor, index) => {
      const expected = right.ancestors[index];
      return expected !== undefined && ancestor.branchId === expected.branchId &&
        ancestor.beginNodeId === expected.beginNodeId && ancestor.endNodeId === expected.endNodeId;
    });
}

function branchInfoFromStoredRecord(branch: CassandraHistoryBranch): CassandraHistoryBranchInfo {
  if (branch.encoding !== proto3Encoding) {
    throw new TypeError(`Cassandra History branch ${branch.branchId} uses unsupported encoding ${branch.encoding}`);
  }
  const stored = HistoryTreeInfoProto.decode(branch.data) as Record<string, unknown>;
  const branchInfo = stored.branchInfo;
  if (!branchInfo || typeof branchInfo !== 'object') {
    throw new TypeError(`Cassandra History branch ${branch.branchId} has no branch metadata`);
  }
  const decoded = decodeCassandraHistoryBranchToken(HistoryBranchProto.encode(branchInfo).finish());
  if (decoded.treeId !== branch.treeId || decoded.branchId !== branch.branchId) {
    throw new TypeError(`Cassandra History branch ${branch.branchId} has conflicting stored metadata`);
  }
  return decoded;
}

function branchCursorToken(cursor: CassandraHistoryBranchCursor): string {
  return Buffer.from(JSON.stringify(cursor), 'utf8').toString('base64url');
}

function decodeBranchCursor(token: string): CassandraHistoryBranchCursor {
  let cursor: unknown;
  try {
    const decoded = Buffer.from(token, 'base64url');
    if (decoded.length === 0 || decoded.toString('base64url') !== token) throw new TypeError();
    cursor = JSON.parse(decoded.toString('utf8')) as unknown;
  } catch {
    throw new TypeError('Cassandra History branch page token is invalid');
  }
  if (!cursor || typeof cursor !== 'object') throw new TypeError('Cassandra History branch page token is invalid');
  const value = cursor as Record<string, unknown>;
  if (value.version !== 1 || typeof value.treeId !== 'string' || typeof value.branchId !== 'string' ||
    typeof value.minimumNodeId !== 'string' || typeof value.maximumNodeId !== 'string' ||
    !Number.isSafeInteger(value.pageSize) || typeof value.reverseOrder !== 'boolean' ||
    !Number.isSafeInteger(value.rangeIndex) || typeof value.nextNodeId !== 'string' ||
    Number(value.pageSize) < 1 || Number(value.rangeIndex) < 0) {
    throw new TypeError('Cassandra History branch page token is invalid');
  }
  return {
    version: 1,
    treeId: uuid(value.treeId, 'page token tree ID').toString(),
    branchId: uuid(value.branchId, 'page token branch ID').toString(),
    minimumNodeId: cassandraInt64(value.minimumNodeId, 'page token minimum node ID').toString(),
    maximumNodeId: cassandraInt64(value.maximumNodeId, 'page token maximum node ID').toString(),
    pageSize: Number(value.pageSize),
    reverseOrder: value.reverseOrder,
    rangeIndex: Number(value.rangeIndex),
    nextNodeId: cassandraInt64(value.nextNodeId, 'page token next node ID').toString(),
  };
}

/** Persists Temporal history branches and event batches in the official Cassandra tables. */
export class CassandraHistoryStore {
  constructor(private readonly connection: CassandraConnection) {}

  /** The branch token of a run's root History branch, whose tree and branch IDs are both the run ID. */
  runBranchToken(runId: string): Uint8Array {
    return createCassandraHistoryBranch(runId, { branchId: runId }).branchToken;
  }

  validateBranchWithFirstNode(
    input: Omit<CassandraHistoryNodeInput, 'branchId'>,
    options: CassandraHistoryBranchOptions = {},
  ): CassandraEncodedHistoryBranch {
    return prepareHistoryBranchFirstNode(input, options).encoded;
  }

  validateNodeInput(input: CassandraHistoryNodeInput): void {
    validateNode(input);
  }

  async createBranchWithFirstNode(
    input: Omit<CassandraHistoryNodeInput, 'branchId'>,
    options: CassandraHistoryBranchOptions = {},
  ): Promise<CassandraEncodedHistoryBranch> {
    const { encoded, nodeInput, expectedNode } = prepareHistoryBranchFirstNode(input, options);
    const existingBranch = await this.getBranch(encoded.branch.treeId, encoded.branch.branchId);
    if (existingBranch && (existingBranch.encoding !== encoded.branch.encoding ||
      !sameBranchInfo(branchInfoFromStoredRecord(existingBranch), branchInfoFromStoredRecord(encoded.branch)))) {
      throw new Error(`Cassandra History branch ${encoded.branch.branchId} already has different metadata`);
    }

    let exactNodeExists = false;
    let pageState: string | undefined;
    do {
      const result = await this.connection.execute(READ_HISTORY_NODE_VERSIONS, [
        expectedNode.treeId,
        expectedNode.branchId,
        expectedNode.nodeId,
      ], {
        fetchSize: 100,
        ...(pageState ? { pageState } : {}),
      });
      for (const row of result.rows) {
        const existingNode = rawHistoryNode(row, encoded.branch.treeId, encoded.branch.branchId);
        if (existingNode.encoding !== proto3Encoding ||
          !Buffer.from(existingNode.data).equals(Buffer.from(expectedNode.data))) {
          throw new Error(`Cassandra History branch ${encoded.branch.branchId} already has different first-node data`);
        }
        if (existingNode.transactionId === expectedNode.transactionId) {
          if (existingNode.previousTransactionId !== expectedNode.previousTransactionId) {
            throw new Error(`Cassandra History branch ${encoded.branch.branchId} already has a different first-node transaction`);
          }
          exactNodeExists = true;
        }
      }
      pageState = result.pageState;
    } while (pageState);

    if (!existingBranch || !exactNodeExists) {
      await this.appendNode(nodeInput, { branch: encoded.branch });
    }
    return encoded;
  }

  async forkBranch(
    branchToken: Uint8Array,
    forkNodeId: bigint,
    options: Omit<CassandraHistoryBranchOptions, 'ancestors'> = {},
  ): Promise<CassandraEncodedHistoryBranch> {
    const branchInfo = decodeCassandraHistoryBranchToken(branchToken);
    const forkNode = cassandraInt64(forkNodeId, 'fork node ID');
    const firstNodeId = branchInfo.ancestors[0]?.beginNodeId ?? 1n;
    if (forkNode <= firstNodeId) {
      throw new RangeError('Cassandra History cannot fork a branch before its second node');
    }

    const inheritedAncestors: CassandraHistoryBranchAncestor[] = [];
    for (const ancestor of branchInfo.ancestors) {
      if (forkNode <= ancestor.beginNodeId) break;
      const endNodeId = forkNode < ancestor.endNodeId ? forkNode : ancestor.endNodeId;
      inheritedAncestors.push({ ...ancestor, endNodeId });
      if (forkNode < ancestor.endNodeId) break;
    }
    const currentBranchBeginNodeId = branchInfo.ancestors.at(-1)?.endNodeId ?? 1n;
    if (forkNode > currentBranchBeginNodeId) {
      inheritedAncestors.push({
        branchId: branchInfo.branchId,
        beginNodeId: currentBranchBeginNodeId,
        endNodeId: forkNode,
      });
    }

    const nodePage = await this.readBranchRawNodes({
      branchToken,
      minimumNodeId: forkNode,
      maximumNodeId: forkNode + 1n,
      pageSize: 1,
    });
    if (!nodePage.nodes.some(node => node.nodeId === forkNode)) {
      throw new Error(`Cassandra History fork node ${forkNode} was not found on the source branch`);
    }

    const now = Date.now();
    const encoded = createCassandraHistoryBranch(branchInfo.treeId, {
      ...options,
      ancestors: inheritedAncestors,
      forkTime: options.forkTime ?? {
        seconds: BigInt(Math.floor(now / 1000)),
        nanos: (now % 1000) * 1_000_000,
      },
    });
    await this.createBranch(encoded.branch);
    return encoded;
  }

  async appendNode(input: CassandraHistoryNodeInput, options: { branch?: CassandraHistoryBranch } = {}): Promise<void> {
    const node = validateNode(input);
    const branch = options.branch ?? await this.getBranch(input.treeId, input.branchId);
    if (!branch) {
      throw new Error(`Cassandra History branch ${input.branchId} was not found`);
    }
    const branchInfo = branchInfoFromStoredRecord(branch);
    if (branchInfo.treeId !== uuid(input.treeId, 'tree ID').toString() ||
      branchInfo.branchId !== uuid(input.branchId, 'branch ID').toString()) {
      throw new Error('Cassandra History branch identity must match the appended node');
    }
    const firstWritableNodeId = branchInfo.ancestors.at(-1)?.endNodeId ?? 1n;
    if (node.nodeId < firstWritableNodeId) {
      throw new RangeError(`Cassandra History branch ${input.branchId} cannot append before node ${firstWritableNodeId}`);
    }
    if (options.branch) await this.createBranch(branch);

    const parameters = [
      node.treeId,
      node.branchId,
      node.nodeId,
      node.previousTransactionId,
      node.transactionId,
      Buffer.from(node.data),
      proto3Encoding,
    ];
    if (!options.branch) {
      await this.connection.execute(INSERT_HISTORY_NODE, parameters);
      return;
    }

    const inserted = await this.connection.execute(
      INSERT_HISTORY_NODE_IF_ABSENT,
      parameters,
      this.connection.conditionalOptions(),
    );
    if (inserted.wasApplied()) return;

    const existingResult = await this.connection.execute(READ_HISTORY_NODE_VERSION, [
      node.treeId,
      node.branchId,
      node.nodeId,
      node.transactionId,
    ]);
    const existingRow = existingResult.rows[0] as Record<string, unknown> | undefined;
    if (!existingRow) {
      throw new Error(`Cassandra History node ${node.nodeId} transaction ${node.transactionId} was concurrently inserted but is not readable`);
    }
    const existingNode = rawHistoryNode(existingRow, node.treeId.toString(), node.branchId.toString());
    if (existingNode.previousTransactionId !== node.previousTransactionId ||
      existingNode.encoding !== proto3Encoding || !Buffer.from(existingNode.data).equals(Buffer.from(node.data))) {
      throw new Error(`Cassandra History node ${node.nodeId} transaction ${node.transactionId} already has different contents`);
    }
  }

  async readNodes(query: CassandraHistoryNodeQuery): Promise<CassandraHistoryNodePage> {
    const page = await this.readRawNodes(query);
    return {
      nodes: page.nodes.map(historyNode),
      ...(page.nextPageToken ? { nextPageToken: page.nextPageToken } : {}),
    };
  }

  async readRawNodes(query: CassandraHistoryNodeQuery): Promise<CassandraRawHistoryNodePage> {
    const result = await this.readNodeRows(query, READ_HISTORY_NODES, READ_HISTORY_NODES_REVERSE);
    const nodes = result.rows.map(row => rawHistoryNode(row, query.treeId, query.branchId));
    return {
      nodes,
      ...(result.pageState ? { nextPageToken: result.pageState } : {}),
    };
  }

  async readNodeMetadata(query: CassandraHistoryNodeQuery): Promise<CassandraHistoryNodeMetadataPage> {
    const result = await this.readNodeRows(query, READ_HISTORY_NODE_METADATA, READ_HISTORY_NODE_METADATA_REVERSE);
    const nodes = result.rows.map(row => ({
      treeId: query.treeId,
      branchId: query.branchId,
      nodeId: cassandraInt64(row.node_id, 'node ID'),
      previousTransactionId: cassandraInt64(row.prev_txn_id, 'previous transaction ID'),
      transactionId: cassandraInt64(row.txn_id, 'transaction ID'),
    }));
    return {
      nodes,
      ...(result.pageState ? { nextPageToken: result.pageState } : {}),
    };
  }

  private readNodeRows(
    query: CassandraHistoryNodeQuery,
    forwardStatement: string,
    reverseStatement: string,
  ): Promise<types.ResultSet> {
    if (!Number.isSafeInteger(query.pageSize) || query.pageSize < 1) {
      throw new RangeError('Cassandra History node page size must be a positive integer');
    }
    const minimumNodeId = cassandraInt64(query.minimumNodeId, 'minimum node ID');
    const maximumNodeId = cassandraInt64(query.maximumNodeId, 'maximum node ID');
    if (minimumNodeId < 1n || maximumNodeId <= minimumNodeId) {
      throw new RangeError('Cassandra History node range must have a positive inclusive minimum and a larger exclusive maximum');
    }
    const statement = query.reverseOrder ? reverseStatement : forwardStatement;
    return this.connection.execute(statement, [
      uuid(query.treeId, 'tree ID'),
      uuid(query.branchId, 'branch ID'),
      minimumNodeId,
      maximumNodeId,
    ], {
      fetchSize: query.pageSize,
      ...(query.nextPageToken ? { pageState: query.nextPageToken } : {}),
    });
  }

  async readBranchNodes(query: CassandraHistoryBranchQuery): Promise<CassandraHistoryNodePage> {
    const page = await this.readBranchRawNodes(query);
    return {
      nodes: page.nodes.map(historyNode),
      ...(page.nextPageToken ? { nextPageToken: page.nextPageToken } : {}),
    };
  }

  async readBranchRawNodes(query: CassandraHistoryBranchQuery): Promise<CassandraRawHistoryNodePage> {
    return this.readBranchRows(query, page => this.readRawNodes(page));
  }

  async readBranchNodeMetadata(query: CassandraHistoryBranchQuery): Promise<CassandraHistoryNodeMetadataPage> {
    return this.readBranchRows(query, page => this.readNodeMetadata(page));
  }

  private async readBranchRows<TNode extends { nodeId: bigint; transactionId: bigint }>(
    query: CassandraHistoryBranchQuery,
    readRange: (query: CassandraHistoryNodeQuery) => Promise<{
      nodes: TNode[];
      nextPageToken?: string;
    }>,
  ): Promise<{ nodes: TNode[]; nextPageToken?: string }> {
    if (!Number.isSafeInteger(query.pageSize) || query.pageSize < 1) {
      throw new RangeError('Cassandra History branch page size must be a positive integer');
    }
    const minimumNodeId = cassandraInt64(query.minimumNodeId, 'minimum branch node ID');
    const maximumNodeId = cassandraInt64(query.maximumNodeId, 'maximum branch node ID');
    if (minimumNodeId < 1n || maximumNodeId <= minimumNodeId) {
      throw new RangeError('Cassandra History branch node range must have a positive minimum and a larger exclusive maximum');
    }

    const branchInfo = decodeCassandraHistoryBranchToken(query.branchToken);
    const branchRecord = await this.getBranch(branchInfo.treeId, branchInfo.branchId);
    if (!branchRecord || !sameBranchInfo(branchInfoFromStoredRecord(branchRecord), branchInfo)) {
      throw new Error(`Cassandra History branch ${branchInfo.branchId} was not found or does not match its token`);
    }
    for (const ancestor of branchInfo.ancestors) {
      if (!await this.getBranch(branchInfo.treeId, ancestor.branchId)) {
        throw new Error(`Cassandra History ancestor branch ${ancestor.branchId} was not found`);
      }
    }

    const ranges: CassandraHistoryNodeRange[] = branchInfo.ancestors.map(ancestor => ({
      branchId: ancestor.branchId,
      minimumNodeId: ancestor.beginNodeId,
      maximumNodeId: ancestor.endNodeId,
    }));
    ranges.push({
      branchId: branchInfo.branchId,
      minimumNodeId: branchInfo.ancestors.at(-1)?.endNodeId ?? 1n,
      maximumNodeId,
    });
    for (let index = 1; index < ranges.length; index += 1) {
      if (ranges[index]!.minimumNodeId < ranges[index - 1]!.maximumNodeId) {
        throw new TypeError('Cassandra History branch ancestry contains overlapping node ranges');
      }
    }
    for (const range of ranges) {
      range.minimumNodeId = range.minimumNodeId > minimumNodeId ? range.minimumNodeId : minimumNodeId;
      range.maximumNodeId = range.maximumNodeId < maximumNodeId ? range.maximumNodeId : maximumNodeId;
    }
    const selectedRanges = ranges.filter(range => range.maximumNodeId > range.minimumNodeId);
    if (query.reverseOrder) selectedRanges.reverse();

    const cursor = query.nextPageToken ? decodeBranchCursor(query.nextPageToken) : undefined;
    const reverseOrder = query.reverseOrder === true;
    if (cursor && (cursor.treeId !== branchInfo.treeId || cursor.branchId !== branchInfo.branchId ||
      cursor.minimumNodeId !== minimumNodeId.toString() || cursor.maximumNodeId !== maximumNodeId.toString() ||
      cursor.pageSize !== query.pageSize || cursor.reverseOrder !== reverseOrder ||
      cursor.rangeIndex < 0 || cursor.rangeIndex >= selectedRanges.length)) {
      throw new TypeError('Cassandra History branch page token does not match the requested branch range');
    }
    if (cursor) {
      const cursorRange = selectedRanges[cursor.rangeIndex]!;
      const nextNodeId = cassandraInt64(cursor.nextNodeId, 'page token next node ID');
      if (nextNodeId < cursorRange.minimumNodeId || nextNodeId >= cursorRange.maximumNodeId) {
        throw new TypeError('Cassandra History branch page token resumes outside its ancestry range');
      }
    }

    const nodes: TNode[] = [];
    const firstRange = cursor?.rangeIndex ?? 0;
    for (let rangeIndex = firstRange; rangeIndex < selectedRanges.length; rangeIndex += 1) {
      const range = selectedRanges[rangeIndex]!;
      const resumeAt = cursor && cursor.rangeIndex === rangeIndex
        ? cassandraInt64(cursor.nextNodeId, 'page token next node ID') : undefined;
      const rangeMinimum = reverseOrder && resumeAt !== undefined
        ? range.minimumNodeId : resumeAt ?? range.minimumNodeId;
      const rangeMaximum = reverseOrder && resumeAt !== undefined
        ? resumeAt + 1n < range.maximumNodeId ? resumeAt + 1n : range.maximumNodeId
        : range.maximumNodeId;
      let rawPageToken: string | undefined;
      let pendingNode: TNode | undefined;

      while (true) {
        const page = await readRange({
          treeId: branchInfo.treeId,
          branchId: range.branchId,
          minimumNodeId: rangeMinimum,
          maximumNodeId: rangeMaximum,
          pageSize: Math.max(64, Math.min(500, query.pageSize * 2)),
          ...(rawPageToken ? { nextPageToken: rawPageToken } : {}),
          reverseOrder,
        });
        for (const node of page.nodes) {
          if (!pendingNode) {
            if (nodes.length >= query.pageSize) {
              return {
                nodes,
                nextPageToken: branchCursorToken({
                  version: 1,
                  treeId: branchInfo.treeId,
                  branchId: branchInfo.branchId,
                  minimumNodeId: minimumNodeId.toString(),
                  maximumNodeId: maximumNodeId.toString(),
                  pageSize: query.pageSize,
                  reverseOrder,
                  rangeIndex,
                  nextNodeId: node.nodeId.toString(),
                }),
              };
            }
            pendingNode = node;
            continue;
          }
          if (node.nodeId === pendingNode.nodeId) {
            if (node.transactionId > pendingNode.transactionId) pendingNode = node;
            continue;
          }
          nodes.push(pendingNode);
          if (nodes.length >= query.pageSize) {
            return {
              nodes,
              nextPageToken: branchCursorToken({
                version: 1,
                treeId: branchInfo.treeId,
                branchId: branchInfo.branchId,
                minimumNodeId: minimumNodeId.toString(),
                maximumNodeId: maximumNodeId.toString(),
                pageSize: query.pageSize,
                reverseOrder,
                rangeIndex,
                nextNodeId: node.nodeId.toString(),
              }),
            };
          }
          pendingNode = node;
        }
        if (page.nextPageToken) {
          rawPageToken = page.nextPageToken;
          continue;
        }
        if (pendingNode) nodes.push(pendingNode);
        break;
      }
    }
    return { nodes };
  }

  async createBranch(branch: CassandraHistoryBranch): Promise<void> {
    const branchInfo = branchInfoFromStoredRecord(branch);
    const inserted = await this.connection.execute(INSERT_HISTORY_BRANCH, [
      uuid(branch.treeId, 'tree ID'),
      uuid(branch.branchId, 'branch ID'),
      Buffer.from(branch.data),
      branch.encoding,
    ], this.connection.conditionalOptions());
    if (inserted.wasApplied()) return;

    const existing = await this.getBranch(branch.treeId, branch.branchId);
    if (!existing || existing.encoding !== branch.encoding ||
      !sameBranchInfo(branchInfoFromStoredRecord(existing), branchInfo)) {
      throw new Error(`Cassandra History branch ${branch.branchId} already has different metadata`);
    }
  }

  async getBranch(treeId: string, branchId: string): Promise<CassandraHistoryBranch | undefined> {
    const result = await this.connection.execute(GET_HISTORY_BRANCH, [
      uuid(treeId, 'tree ID'), uuid(branchId, 'branch ID'),
    ]);
    return branchRecord(result.rows[0], treeId);
  }

  async getBranchForToken(token: Uint8Array): Promise<CassandraHistoryBranch | undefined> {
    const branchInfo = decodeCassandraHistoryBranchToken(token);
    return this.getBranch(branchInfo.treeId, branchInfo.branchId);
  }

  async listBranchesPage(treeId: string, pageSize: number, nextPageToken?: string): Promise<CassandraHistoryBranchPage> {
    if (!Number.isSafeInteger(pageSize) || pageSize < 1) {
      throw new RangeError('Cassandra History branch page size must be a positive integer');
    }
    const result = await this.connection.execute(LIST_HISTORY_BRANCHES, [uuid(treeId, 'tree ID')], {
      fetchSize: pageSize,
      ...(nextPageToken ? { pageState: nextPageToken } : {}),
    });
    return {
      branches: result.rows.map(row => branchRecord(row, treeId)!),
      ...(result.pageState ? { nextPageToken: result.pageState } : {}),
    };
  }

  async listAllBranchesPage(pageSize: number, nextPageToken?: string): Promise<CassandraHistoryBranchPage> {
    if (!Number.isSafeInteger(pageSize) || pageSize < 1) {
      throw new RangeError('Cassandra History branch page size must be a positive integer');
    }
    const result = await this.connection.execute(SCAN_HISTORY_BRANCHES, [], {
      fetchSize: pageSize,
      ...(nextPageToken ? { pageState: nextPageToken } : {}),
    });
    const branches = result.rows.map(row => {
      const treeId = uuid(String(row.tree_id), 'tree ID').toString();
      return branchRecord(row, treeId)!;
    });
    return {
      branches,
      ...(result.pageState ? { nextPageToken: result.pageState } : {}),
    };
  }

  async getHistoryTree(branchToken: Uint8Array): Promise<CassandraHistoryBranch[]> {
    const branchInfo = decodeCassandraHistoryBranchToken(branchToken);
    const branches: CassandraHistoryBranch[] = [];
    let nextPageToken: string | undefined;
    do {
      const page = await this.listBranchesPage(branchInfo.treeId, 100, nextPageToken);
      branches.push(...page.branches);
      nextPageToken = page.nextPageToken;
    } while (nextPageToken);
    return branches;
  }

  async listBranches(treeId: string): Promise<CassandraHistoryBranch[]> {
    const branches: CassandraHistoryBranch[] = [];
    let nextPageToken: string | undefined;
    do {
      const page = await this.listBranchesPage(treeId, 500, nextPageToken);
      branches.push(...page.branches);
      nextPageToken = page.nextPageToken;
    } while (nextPageToken);
    return branches;
  }

  async deleteNode(treeId: string, branchId: string, nodeId: bigint, transactionId: bigint): Promise<void> {
    await this.connection.execute(DELETE_HISTORY_NODE, [
      uuid(treeId, 'tree ID'),
      uuid(branchId, 'branch ID'),
      cassandraInt64(nodeId, 'node ID'),
      cassandraInt64(transactionId, 'transaction ID'),
    ]);
  }

  async deleteBranch(treeId: string, branchId: string, ranges: CassandraHistoryBranchRange[]): Promise<void> {
    const tree = uuid(treeId, 'tree ID');
    const branch = uuid(branchId, 'branch ID');
    const statements: CassandraStatement[] = [{ query: DELETE_HISTORY_BRANCH, parameters: [tree, branch] }];
    for (const range of ranges) {
      const beginNodeId = cassandraInt64(range.beginNodeId, 'branch range node ID');
      if (beginNodeId < 1n) throw new RangeError('Cassandra History branch range node ID must be positive');
      statements.push({
        query: DELETE_HISTORY_NODE_RANGE,
        parameters: [tree, uuid(range.branchId, 'branch range ID'), beginNodeId],
      });
    }
    await this.connection.batch(statements);
  }

  async deleteHistoryTree(treeId: string): Promise<void> {
    const tree = uuid(treeId, 'tree ID');
    await this.connection.batch([
      { query: DELETE_HISTORY_TREE_BRANCHES, parameters: [tree] },
      { query: DELETE_HISTORY_TREE_NODES, parameters: [tree] },
    ]);
  }
}
