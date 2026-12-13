import type {
  CassandraHistoryBranchOptions,
  CassandraHistoryBranchQuery,
  CassandraHistoryNodeInput,
  CassandraHistoryNodePage,
} from './cassandra-history.js';
import { CassandraHistoryStore } from './cassandra-history.js';
import type {
  CassandraWorkflowExecutionCreateInput,
  CassandraWorkflowExecutionKey,
  CassandraWorkflowCurrentExecutionKey,
  CassandraWorkflowExecutionRecord,
  CassandraWorkflowExecutionUpdateInput,
  CassandraCurrentExecutionRecord,
} from './cassandra-workflows.js';
import type { MatchingTaskSnapshot } from '../domain.js';
import { CassandraHistoryMatchingOutboxStore } from './cassandra-history-matching-outbox.js';
import type { CassandraHistoryTask } from './cassandra-history-tasks.js';
import {
  assertCassandraWorkflowDatabaseRecordVersion,
  CassandraWorkflowMutableStateStore,
} from './cassandra-workflows.js';
import type { CassandraConnection, CassandraStatement } from './cassandra.js';
import { cassandraInt64 } from './cassandra-int64.js';
import { temporal } from '../temporal-proto.js';
import { decodeCassandraHistoryBranchToken } from './cassandra-history.js';
import {
  attachCassandraWorkflowHistoryBranch,
  decodeCassandraWorkflowRecord,
  readCassandraWorkflowCreateRequestId,
  readCassandraWorkflowVersionHistories,
  setCassandraWorkflowVersionHistories,
  type CassandraDecodedWorkflowRecord,
  type CassandraWorkflowVersionHistoryItem,
} from './cassandra-workflow-record-codec.js';

function applyHistoryEventToVersionItems(
  items: CassandraWorkflowVersionHistoryItem[],
  eventBytes: Uint8Array,
): void {
  const event = temporal.api.history.v1.HistoryEvent.decode(eventBytes);
  const eventId = cassandraInt64(event.eventId, 'History event ID');
  const version = cassandraInt64(event.version, 'History event version');
  const lastItem = items.at(-1);
  if (eventId < 1n || (lastItem && (eventId <= lastItem.eventId || version < lastItem.version))) {
    throw new RangeError('Cassandra workflow History version history cannot move backward');
  }
  if (!lastItem || version > lastItem.version) items.push({ eventId, version });
  else items[items.length - 1] = { eventId, version };
}

function historyVersionItems(events: readonly Uint8Array[]): CassandraWorkflowVersionHistoryItem[] {
  const items: CassandraWorkflowVersionHistoryItem[] = [];
  for (const event of events) applyHistoryEventToVersionItems(items, event);
  return items;
}

function applyHistoryEventsToVersionHistories(
  snapshot: CassandraWorkflowExecutionCreateInput['snapshot'],
  nodes: readonly CassandraHistoryNodeInput[],
): CassandraWorkflowExecutionCreateInput['snapshot'] {
  const versionHistories = readCassandraWorkflowVersionHistories(snapshot);
  if (!versionHistories) {
    throw new Error('Cassandra workflow History version histories are required before appending events');
  }
  const currentHistory = versionHistories.histories[versionHistories.currentVersionHistoryIndex]!;
  let expectedEventId = currentHistory.items.at(-1)!.eventId + 1n;
  const nextEventId = cassandraInt64(snapshot.nextEventId, 'next_event_id');
  if (nextEventId < expectedEventId) {
    throw new RangeError('Cassandra workflow next_event_id must follow its persisted History');
  }
  if (nodes.length === 0) return snapshot;

  const activeBranch = decodeCassandraHistoryBranchToken(currentHistory.branchToken);
  const items = currentHistory.items.map(item => ({ ...item }));

  for (const node of nodes) {
    if (node.treeId.toLowerCase() !== activeBranch.treeId || node.branchId.toLowerCase() !== activeBranch.branchId) {
      throw new TypeError('Cassandra workflow History updates must append to its current version-history branch');
    }
    if (node.events.length === 0 || cassandraInt64(node.nodeId, 'History node ID') !== expectedEventId) {
      throw new RangeError(`Cassandra workflow History node must begin at event ${expectedEventId}`);
    }
    for (const eventBytes of node.events) {
      const event = temporal.api.history.v1.HistoryEvent.decode(eventBytes);
      const eventId = cassandraInt64(event.eventId, 'History event ID');
      if (eventId !== expectedEventId) {
        throw new RangeError(`Cassandra workflow History event ID ${eventId} does not follow ${expectedEventId - 1n}`);
      }
      applyHistoryEventToVersionItems(items, eventBytes);
      expectedEventId += 1n;
    }
  }
  if (nextEventId < expectedEventId) {
    throw new RangeError('Cassandra workflow next_event_id must follow its appended History');
  }

  const histories = versionHistories.histories.map((history, index) => index === versionHistories.currentVersionHistoryIndex
    ? { ...history, items }
    : history);
  return setCassandraWorkflowVersionHistories(snapshot, {
    ...versionHistories,
    histories,
  });
}

function newHistoryBranchVersionItems(
  snapshot: CassandraWorkflowExecutionCreateInput['snapshot'],
  branch: CassandraNewWorkflowHistoryBranch,
): CassandraWorkflowVersionHistoryItem[] {
  if (branch.firstNode.events.length === 0) {
    throw new RangeError('Cassandra workflow History branch first node must contain events');
  }
  let items: CassandraWorkflowVersionHistoryItem[] = [];
  const ancestors = branch.options?.ancestors ?? [];
  if (ancestors.length > 0) {
    const versionHistories = readCassandraWorkflowVersionHistories(snapshot);
    if (!versionHistories) {
      throw new Error('Cassandra workflow fork requires existing History version histories');
    }
    const sourceBranchId = ancestors.at(-1)!.branchId.toLowerCase();
    const sourceHistory = versionHistories.histories.find(history =>
      decodeCassandraHistoryBranchToken(history.branchToken).branchId === sourceBranchId);
    if (!sourceHistory) throw new Error(`Cassandra workflow fork source branch ${sourceBranchId} has no version history`);
    const inheritedThroughEventId = cassandraInt64(branch.firstNode.nodeId, 'fork node ID') - 1n;
    if (inheritedThroughEventId < 1n) throw new RangeError('Cassandra workflow fork must inherit at least one event');
    const forkVersion = sourceHistory.items.find(item => item.eventId >= inheritedThroughEventId)?.version;
    if (forkVersion === undefined) throw new RangeError('Cassandra workflow fork point is beyond its source version history');
    items = sourceHistory.items
      .filter(item => item.eventId < inheritedThroughEventId)
      .map(item => ({ ...item }));
    const previous = items.at(-1);
    if (previous && forkVersion < previous.version) {
      throw new RangeError('Cassandra workflow fork version history cannot move backward');
    }
    if (previous?.version === forkVersion) items[items.length - 1] = { eventId: inheritedThroughEventId, version: forkVersion };
    else items.push({ eventId: inheritedThroughEventId, version: forkVersion });
  }

  let expectedEventId = items.at(-1)?.eventId === undefined ? 1n : items.at(-1)!.eventId + 1n;
  if (cassandraInt64(branch.firstNode.nodeId, 'History node ID') !== expectedEventId) {
    throw new RangeError(`Cassandra workflow History branch must begin at event ${expectedEventId}`);
  }
  for (const eventBytes of branch.firstNode.events) {
    const event = temporal.api.history.v1.HistoryEvent.decode(eventBytes);
    const eventId = cassandraInt64(event.eventId, 'History event ID');
    if (eventId !== expectedEventId) {
      throw new RangeError(`Cassandra fork History event ID ${eventId} does not follow ${expectedEventId - 1n}`);
    }
    applyHistoryEventToVersionItems(items, eventBytes);
    expectedEventId += 1n;
  }
  if (items.length === 0 || cassandraInt64(snapshot.nextEventId, 'next_event_id') < expectedEventId) {
    throw new RangeError('Cassandra workflow next_event_id must follow its new History branch');
  }
  return items;
}

function applyNewHistoryBranchToVersionHistories(
  snapshot: CassandraWorkflowExecutionCreateInput['snapshot'],
  branch: CassandraNewWorkflowHistoryBranch,
  branchToken: Uint8Array,
): CassandraWorkflowExecutionCreateInput['snapshot'] {
  if (branch.firstNode.treeId.toLowerCase() !== snapshot.runId.toLowerCase()) return snapshot;
  const branchInfo = decodeCassandraHistoryBranchToken(branchToken);
  const versionHistories = readCassandraWorkflowVersionHistories(snapshot);
  if (versionHistories?.histories.some(history =>
    decodeCassandraHistoryBranchToken(history.branchToken).branchId === branchInfo.branchId)) {
    throw new TypeError(`Cassandra workflow History branch ${branchInfo.branchId} is already in version histories`);
  }
  const items = newHistoryBranchVersionItems(snapshot, branch);
  const histories = [...(versionHistories?.histories ?? []), { branchToken, items }];
  return setCassandraWorkflowVersionHistories(snapshot, {
    currentVersionHistoryIndex: histories.length - 1,
    histories,
  });
}

export interface CassandraNewWorkflowHistoryBranch {
  firstNode: Omit<CassandraHistoryNodeInput, 'branchId'>;
  options?: CassandraHistoryBranchOptions;
}

export interface CassandraCreateWorkflowExecutionRequest {
  mutableState: CassandraWorkflowExecutionCreateInput;
  firstHistoryNode: Omit<CassandraHistoryNodeInput, 'branchId'>;
  branchOptions?: CassandraHistoryBranchOptions;
}

export interface CassandraUpdateWorkflowExecutionRequest {
  mutableState: CassandraWorkflowExecutionUpdateInput;
  updateHistoryNodes?: readonly CassandraHistoryNodeInput[];
  newWorkflowHistoryBranches?: readonly CassandraNewWorkflowHistoryBranch[];
  matchingTaskSnapshots?: readonly MatchingTaskSnapshot[];
}

/** Composes Cassandra History node writes with mutable-state persistence. */
export class CassandraExecutionStore {
  private readonly history: CassandraHistoryStore;
  private readonly mutableState: CassandraWorkflowMutableStateStore;
  private readonly matchingOutbox: CassandraHistoryMatchingOutboxStore;

  constructor(connection: CassandraConnection) {
    this.history = new CassandraHistoryStore(connection);
    this.mutableState = new CassandraWorkflowMutableStateStore(connection);
    this.matchingOutbox = new CassandraHistoryMatchingOutboxStore(connection);
  }

  async createWorkflowExecution(
    request: CassandraCreateWorkflowExecutionRequest,
  ): Promise<{ applied: boolean; branchToken: Uint8Array }> {
    const prepared = await this.prepareWorkflowExecutionCreate(request);
    const applied = await this.mutableState.createWorkflowExecution({
      ...request.mutableState,
      snapshot: prepared.snapshot,
    });
    return { applied, branchToken: prepared.branchToken };
  }

  private async prepareWorkflowExecutionCreate(
    request: CassandraCreateWorkflowExecutionRequest,
  ): Promise<{ snapshot: CassandraCreateWorkflowExecutionRequest['mutableState']['snapshot']; branchToken: Uint8Array; statements: CassandraStatement[] }> {
    const { snapshot } = request.mutableState;
    if (request.firstHistoryNode.treeId !== snapshot.runId) {
      throw new TypeError('Cassandra workflow History tree ID must match its run ID');
    }

    const branchOptions = {
      ...request.branchOptions,
      branchId: request.branchOptions?.branchId ?? snapshot.runId,
    };
    const initialHistoryItems = historyVersionItems(request.firstHistoryNode.events);
    const preparedBranch = this.history.validateBranchWithFirstNode(request.firstHistoryNode, branchOptions);
    const snapshotWithHistoryBranch = attachCassandraWorkflowHistoryBranch(
      snapshot,
      preparedBranch.branchToken,
      initialHistoryItems,
    );
    const lastInitialEventId = initialHistoryItems.at(-1)!.eventId;
    if (cassandraInt64(snapshot.nextEventId, 'next_event_id') <= lastInitialEventId) {
      throw new RangeError('Cassandra workflow next_event_id must follow its initial History');
    }
    const branch = await this.history.createBranchWithFirstNode(
      request.firstHistoryNode,
      branchOptions,
    );
    return {
      snapshot: snapshotWithHistoryBranch,
      branchToken: branch.branchToken,
      statements: this.mutableState.createWorkflowExecutionStatements({
        ...request.mutableState,
        snapshot: snapshotWithHistoryBranch,
      }),
    };
  }

  async updateWorkflowExecution(
    request: CassandraUpdateWorkflowExecutionRequest,
    successorRequest?: CassandraCreateWorkflowExecutionRequest,
  ): Promise<{ applied: boolean; newBranchTokens: Uint8Array[] }> {
    assertCassandraWorkflowDatabaseRecordVersion(
      request.mutableState.expectedDatabaseRecordVersion,
      request.mutableState.snapshot.databaseRecordVersion,
    );
    const updateHistoryNodes = request.updateHistoryNodes ?? [];
    const successor = successorRequest
      ? await this.prepareWorkflowExecutionCreate(successorRequest)
      : undefined;
    let snapshot = applyHistoryEventsToVersionHistories(request.mutableState.snapshot, updateHistoryNodes);
    const newWorkflowHistoryBranches = request.newWorkflowHistoryBranches ?? [];
    const branchOptionsByInput = new Map<CassandraNewWorkflowHistoryBranch, CassandraHistoryBranchOptions>();
    for (const branch of newWorkflowHistoryBranches) {
      historyVersionItems(branch.firstNode.events);
      const prepared = this.history.validateBranchWithFirstNode(branch.firstNode, branch.options);
      branchOptionsByInput.set(branch, {
        ...branch.options,
        branchId: prepared.branch.branchId,
      });
    }
    for (const node of updateHistoryNodes) this.history.validateNodeInput(node);

    const sameRunBranches = newWorkflowHistoryBranches.filter(branch =>
      branch.firstNode.treeId.toLowerCase() === request.mutableState.snapshot.runId.toLowerCase());
    if (sameRunBranches.length > 1) {
      throw new TypeError('Cassandra workflow update can select only one new active History branch');
    }
    const existingHistoryBranchIds = new Set((readCassandraWorkflowVersionHistories(snapshot)?.histories ?? [])
      .map(history => decodeCassandraHistoryBranchToken(history.branchToken).branchId));
    for (const branch of sameRunBranches) {
      const branchId = branchOptionsByInput.get(branch)!.branchId!.toLowerCase();
      if (existingHistoryBranchIds.has(branchId)) {
        throw new TypeError(`Cassandra workflow History branch ${branchId} is already in version histories`);
      }
      newHistoryBranchVersionItems(snapshot, branch);
    }

    for (const node of updateHistoryNodes) {
      await this.history.appendNode(node);
    }

    const createdBranches: Array<{ branch: CassandraNewWorkflowHistoryBranch; branchToken: Uint8Array }> = [];
    for (const branch of newWorkflowHistoryBranches) {
      const encoded = await this.history.createBranchWithFirstNode(
        branch.firstNode,
        branchOptionsByInput.get(branch),
      );
      createdBranches.push({ branch, branchToken: encoded.branchToken });
    }

    for (const created of sameRunBranches) {
      const createdBranch = createdBranches.find(candidate => candidate.branch === created);
      if (!createdBranch) throw new Error('Cassandra workflow update branch token could not be resolved');
      snapshot = applyNewHistoryBranchToVersionHistories(snapshot, created, createdBranch.branchToken);
    }
    const applied = await this.mutableState.updateWorkflowExecution({
      ...request.mutableState,
      snapshot,
      additionalStatements: [
        ...(request.mutableState.additionalStatements ?? []),
        ...(successor?.statements ?? []),
        ...this.matchingOutbox.statements(snapshot.shardId, request.matchingTaskSnapshots ?? []),
      ],
    });
    return {
      applied,
      newBranchTokens: [
        ...createdBranches.map(created => created.branchToken),
        ...(successor ? [successor.branchToken] : []),
      ],
    };
  }

  getWorkflowExecution(key: CassandraWorkflowExecutionKey): Promise<CassandraWorkflowExecutionRecord | undefined> {
    return this.mutableState.getWorkflowExecution(key);
  }

  async getWorkflowRecord(key: CassandraWorkflowExecutionKey): Promise<CassandraDecodedWorkflowRecord | undefined> {
    const record = await this.mutableState.getWorkflowExecution(key);
    return record ? decodeCassandraWorkflowRecord(record) : undefined;
  }

  async getWorkflowRecordByStartRequest(
    key: Omit<CassandraWorkflowExecutionKey, 'runId'>,
    requestId: string,
  ): Promise<CassandraDecodedWorkflowRecord | undefined> {
    const candidates = await this.mutableState.getWorkflowExecutionStatesByWorkflow(key);
    for (const candidate of candidates) {
      if (readCassandraWorkflowCreateRequestId(candidate.executionState) !== requestId) continue;
      return this.getWorkflowRecord({ ...key, runId: candidate.runId });
    }
    return undefined;
  }

  getCurrentExecution(key: CassandraWorkflowCurrentExecutionKey): Promise<CassandraCurrentExecutionRecord | undefined> {
    return this.mutableState.getCurrentExecution(key);
  }

  readHistoryBranch(query: CassandraHistoryBranchQuery): Promise<CassandraHistoryNodePage> {
    return this.history.readBranchNodes(query);
  }

  async deleteWorkflowExecution(
    key: CassandraWorkflowExecutionKey,
    expectedShardRangeId: bigint,
    deleteTasks: readonly CassandraHistoryTask[] = [],
    additionalStatements: readonly CassandraStatement[] = [],
  ): Promise<void> {
    return this.mutableState.deleteWorkflowExecution(key, expectedShardRangeId, deleteTasks, additionalStatements);
  }

  deleteHistoryTree(treeId: string): Promise<void> {
    return this.history.deleteHistoryTree(treeId);
  }

  deleteCurrentExecution(
    key: CassandraWorkflowCurrentExecutionKey,
    expectedRunId: string,
    expectedShardRangeId: bigint,
  ): Promise<boolean> {
    return this.mutableState.deleteCurrentExecution(key, expectedRunId, expectedShardRangeId);
  }
}
