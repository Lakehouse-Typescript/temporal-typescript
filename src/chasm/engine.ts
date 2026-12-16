import { randomUUID } from 'node:crypto';
import type {
  ChasmExecutionKey,
  ChasmExecutionListEntry,
  ChasmExecutionFilter,
  ChasmExecutionPage,
  ChasmExecutionPageCursor,
  ChasmExecutionRecord,
  ChasmComponentRef,
  ChasmNodeRecord,
  ChasmRefConsistencyLevel,
  ChasmTaskKind,
  ChasmTaskRecord,
  ChasmUpdateWithStartCommit,
  ChasmLifecycleState,
  ChasmVisibilitySnapshot,
} from '../domain.js';
import type { NativeAsyncEventStore } from '../persistence/store.js';
import { compareStringsOrdinal } from '../string-order.js';
import { monotonicNow } from '../timers.js';
import { DEFAULT_HISTORY_SHARD_COUNT, workflowHistoryShardId } from '../history/history-shards.js';
import type {
  BusinessIdReuseLimiter,
  BusinessIdReuseReservation,
} from '../history/business-id-reuse-limiter.js';
import {
  ChasmRegistry,
  CHASM_DELETE_EXECUTION_TASK_TYPE_ID,
  type ChasmComponentDefinition,
  type ChasmComponentResult,
  type ChasmScheduledTask,
  type ChasmTaskContext,
  type ChasmNodeMutation,
  type ChasmTransitionContext,
  type ChasmTerminateComponentRequest,
  type RegisteredChasmComponent,
} from './registry.js';
import { chasmSystemSearchAttributes, normalizeChasmVisibilityValues } from './visibility.js';
import { parseVisibilityOrderBy, parseVisibilityQueryExpression } from '../visibility-query.js';
import { scheduleTimeout } from '../timers.js';

export interface StartChasmExecutionInput<Input = unknown> {
  namespaceId: string;
  businessId: string;
  archetype: string | number;
  input: Input;
  runId?: string;
  requestId?: string;
  now?: number;
}

export interface ChasmStartResult {
  execution: ChasmExecutionRecord;
  created: boolean;
}

export interface DeleteChasmExecutionInput {
  key: ChasmExecutionKey;
  request?: ChasmTerminateComponentRequest;
  now?: number;
}

export interface ListChasmExecutionsInput {
  namespaceId: string;
  archetype: string | number;
  businessId?: string;
  runId?: string;
  state?: ChasmLifecycleState;
  startTimeAfter?: number;
  startTimeBefore?: number;
  closeTimeAfter?: number;
  closeTimeBefore?: number;
  query?: string;
  orderBy?: string;
  pageSize?: number;
  offset?: number;
  now?: number;
}

export interface UpdateWithStartChasmExecutionInput<Input = unknown, Event = unknown> {
  namespaceId: string;
  businessId: string;
  archetype: string | number;
  input: Input;
  event: Event;
  runId?: string;
  requestId?: string;
  now?: number;
}

export interface ChasmUpdateWithStartResult<Output = unknown> {
  execution: ChasmExecutionRecord;
  created: boolean;
  deduplicated: boolean;
  output?: Output;
}

export interface ChasmDeleteExecutionResult {
  accepted: boolean;
  scheduled: boolean;
}

export interface UpdateChasmComponentInput<Event = unknown> {
  key: ChasmExecutionKey;
  path?: string[];
  event: Event;
  expectedTransitionCount?: number;
  expectedInitialTransitionCount?: number;
  now?: number;
}

export interface UpdateChasmComponentFromRefInput<Event = unknown> {
  reference: ChasmComponentRef;
  consistencyLevel?: ChasmRefConsistencyLevel;
  event: Event;
  now?: number;
}

export interface PollChasmComponentOptions {
  timeoutMs?: number;
  pollIntervalMs?: number;
  signal?: AbortSignal;
}

export interface PolledChasmComponent<State = unknown> {
  execution: ChasmExecutionRecord;
  state: State;
}

interface ResolvedChasmTransition<State = unknown> {
  state: State;
  output?: unknown;
  lifecycleState?: ChasmLifecycleState;
  tasks: ChasmTaskRecord[];
  nodes: ChasmNodeMutation[];
  nextTransitionOffset: number;
}

interface ResolvedNodeMutations {
  nodes: ChasmNodeRecord[];
  upsertNodes: ChasmNodeRecord[];
  deleteNodePaths: string[][];
}

export class ChasmExecutionNotFoundError extends Error {
  constructor(key: ChasmExecutionKey) {
    super(`CHASM execution ${key.businessId}/${key.runId} was not found`);
    this.name = 'ChasmExecutionNotFoundError';
  }
}

export class ChasmExecutionAlreadyStartedError extends Error {
  constructor(key: Pick<ChasmExecutionKey, 'namespaceId' | 'businessId' | 'archetypeId'>) {
    super(`CHASM execution ${key.businessId} is already running`);
    this.name = 'ChasmExecutionAlreadyStartedError';
  }
}

export class ChasmExecutionClosedError extends Error {
  constructor(key: ChasmExecutionKey) {
    super(`CHASM execution ${key.businessId}/${key.runId} is closed`);
    this.name = 'ChasmExecutionClosedError';
  }
}

export class ChasmConcurrentUpdateError extends Error {
  constructor(key: ChasmExecutionKey) {
    super(`CHASM execution ${key.businessId}/${key.runId} changed during the update`);
    this.name = 'ChasmConcurrentUpdateError';
  }
}

export class ChasmEngine {
  private readonly pollWaiters = new Map<string, Set<() => void>>();

  constructor(
    private readonly store: NativeAsyncEventStore,
    private readonly registry: ChasmRegistry,
    private readonly historyShardCount = DEFAULT_HISTORY_SHARD_COUNT,
    private readonly businessIdReuseLimiter?: BusinessIdReuseLimiter,
  ) {}

  async startExecution<Input>(input: StartChasmExecutionInput<Input>): Promise<ChasmStartResult> {
    const component = this.component(input.archetype);
    const now = input.now ?? Date.now();
    const runId = input.runId ?? randomUUID();
    const requestId = input.requestId ?? randomUUID();
    const key: ChasmExecutionKey = {
      namespaceId: input.namespaceId,
      businessId: input.businessId,
      runId,
      archetypeId: component.archetypeId,
    };
    const context: ChasmTransitionContext = {
      namespaceId: input.namespaceId,
      businessId: input.businessId,
      runId,
      archetypeId: component.archetypeId,
      transitionCount: 1,
      now,
      nodes: [],
    };
    const initialized = component.definition.initialize(input.input, context);
    const resolved = this.resolveTasks(component, key, [], initialized, 1, now, []);
    const lifecycleState = resolved.lifecycleState ?? 'running';
    const encodedState = this.serializeState(component.definition, resolved.state);
    const record: ChasmExecutionRecord = {
      ...key,
      historyShardId: workflowHistoryShardId(input.namespaceId, input.businessId, this.historyShardCount),
      createRequestId: requestId,
      state: lifecycleState,
      transitionCount: 1,
      startTime: now,
      lastUpdateTime: now,
      ...(this.isClosed(lifecycleState) ? { closeTime: now } : {}),
      data: new TextEncoder().encode('{}'),
      dataEncoding: 'json/plain',
    };
    const rootNode: ChasmNodeRecord = {
      ...key,
      path: [],
      typeId: component.archetypeId,
      kind: 'component',
      initialTransitionCount: 1,
      lastUpdateTransitionCount: 1,
      metadata: new TextEncoder().encode(JSON.stringify({ type: component.fullyQualifiedName })),
      metadataEncoding: 'json/plain',
      data: encodedState.data,
      dataEncoding: encodedState.encoding,
    };
    const nodeChanges = this.applyNodeMutations(key, [rootNode], resolved.nodes, 1, component.archetypeId);
    const previous = await this.store.getCurrentChasmExecution(
      input.namespaceId, input.businessId, component.archetypeId,
    );
    const businessIdReuseReservation = (!previous || this.isClosed(previous.state)) &&
      previous?.createRequestId !== requestId
      ? await this.reserveBusinessIdReuse(
        input.namespaceId, input.businessId, `chasm:${component.archetypeId}`,
      )
      : undefined;
    try {
      const created = await this.store.createChasmExecution({
        record,
        nodes: nodeChanges.upsertNodes,
        tasks: resolved.tasks,
        visibility: this.createVisibilitySnapshot(key, nodeChanges.nodes, now, record.transitionCount),
      });
      if (created) {
        businessIdReuseReservation?.commit();
        this.notifyExecution(key);
        return { execution: record, created: true };
      }

      const original = await this.store.getChasmExecutionByCreateRequest(
        input.namespaceId, input.businessId, component.archetypeId, record.createRequestId,
      );
      if (original) return { execution: original, created: false };
      const current = await this.store.getCurrentChasmExecution(input.namespaceId, input.businessId, component.archetypeId);
      if (current && (current.state === 'running' || current.state === 'paused')) {
        throw new ChasmExecutionAlreadyStartedError(current);
      }
      throw new Error(`CHASM execution ${input.businessId} could not be created`);
    } finally {
      businessIdReuseReservation?.release();
    }
  }

  async updateWithStartExecution<Input, Event = unknown, Output = unknown>(
    input: UpdateWithStartChasmExecutionInput<Input, Event>,
  ): Promise<ChasmUpdateWithStartResult<Output>> {
    const component = this.component(input.archetype);
    const requestId = input.requestId;
    const startRunId = input.runId ?? randomUUID();
    let lastKey: ChasmExecutionKey = {
      namespaceId: input.namespaceId,
      businessId: input.businessId,
      runId: startRunId,
      archetypeId: component.archetypeId,
    };

    if (requestId) {
      const previous = await this.store.getChasmUpdateWithStartRequest(
        input.namespaceId,
        input.businessId,
        component.archetypeId,
        requestId,
      );
      if (previous) return { execution: previous, created: false, deduplicated: true };
    }

    let businessIdReuseReservation: BusinessIdReuseReservation | undefined;
    try {
      for (let attempt = 0; attempt < 32; attempt++) {
        const now = input.now ?? Date.now();
        const current = await this.store.getCurrentChasmExecution(
          input.namespaceId,
          input.businessId,
          component.archetypeId,
        );

        let commitInput: ChasmUpdateWithStartCommit;
        let output: unknown;
        if (current && (current.state === 'running' || current.state === 'paused')) {
          lastKey = current;
          const nodes = await this.store.listChasmNodes(current);
          const rootNode = nodes.find(node => node.path.length === 0 && node.kind === 'component' && node.typeId === component.archetypeId);
          if (!rootNode || rootNode.data === undefined) {
            throw new Error(`CHASM root component state for ${current.businessId}/${current.runId} is unavailable`);
          }
          const transitionContext: ChasmTransitionContext = {
            namespaceId: current.namespaceId,
            businessId: current.businessId,
            runId: current.runId,
            archetypeId: current.archetypeId,
            transitionCount: current.transitionCount + 1,
            now,
            nodes,
          };
          const state = this.deserializeState(component.definition, rootNode.data, rootNode.dataEncoding, current);
          const result = component.definition.transition(state, input.event, transitionContext);
          const update = this.createTransitionCommit(current, [], rootNode, nodes, component, result, now);
          commitInput = { update, ...(requestId === undefined ? {} : { requestId }) };
          output = result.output;
        } else {
          businessIdReuseReservation ??= await this.reserveBusinessIdReuse(
            input.namespaceId, input.businessId, `chasm:${component.archetypeId}`,
          );
          const key: ChasmExecutionKey = {
            namespaceId: input.namespaceId,
            businessId: input.businessId,
            runId: startRunId,
            archetypeId: component.archetypeId,
          };
          lastKey = key;
          const initialContext: ChasmTransitionContext = {
            namespaceId: input.namespaceId,
            businessId: input.businessId,
            runId: startRunId,
            archetypeId: component.archetypeId,
            transitionCount: 1,
            now,
            nodes: [],
          };
          const initialized = component.definition.initialize(input.input, initialContext);
          const resolvedStart = this.resolveTasks(component, key, [], initialized, 1, now, []);
          const initialState = this.serializeState(component.definition, resolvedStart.state);
          const initialRoot: ChasmNodeRecord = {
            ...key,
            path: [],
            typeId: component.archetypeId,
            kind: 'component',
            initialTransitionCount: 1,
            lastUpdateTransitionCount: 1,
            metadata: new TextEncoder().encode(JSON.stringify({ type: component.fullyQualifiedName })),
            metadataEncoding: 'json/plain',
            data: initialState.data,
            dataEncoding: initialState.encoding,
          };
          const initialNodeChanges = this.applyNodeMutations(key, [initialRoot], resolvedStart.nodes, 1, component.archetypeId);
          const updateContext: ChasmTransitionContext = {
            ...initialContext,
            transitionCount: 1,
            nodes: initialNodeChanges.nodes,
          };
          const result = component.definition.transition(resolvedStart.state, input.event, updateContext);
          const resolvedUpdate = this.resolveTasks(
            component,
            key,
            [],
            result,
            1,
            now,
            initialNodeChanges.nodes,
            resolvedStart.nextTransitionOffset,
          );
          const finalState = this.serializeState(component.definition, resolvedUpdate.state);
          const lifecycleState = resolvedUpdate.lifecycleState ?? resolvedStart.lifecycleState ?? 'running';
          const record: ChasmExecutionRecord = {
            ...key,
            historyShardId: workflowHistoryShardId(input.namespaceId, input.businessId, this.historyShardCount),
            createRequestId: randomUUID(),
            state: lifecycleState,
            transitionCount: 1,
            startTime: now,
            lastUpdateTime: now,
            ...(this.isClosed(lifecycleState) ? { closeTime: now } : {}),
            data: new TextEncoder().encode('{}'),
            dataEncoding: 'json/plain',
          };
          const initializedRoot = initialNodeChanges.nodes.find(node => node.path.length === 0);
          if (!initializedRoot) throw new Error('CHASM start plan must preserve its root component node');
          const finalNodes = this.applyNodeMutations(key, [
            ...initialNodeChanges.nodes.filter(node => node.path.length !== 0),
            { ...initializedRoot, data: finalState.data, dataEncoding: finalState.encoding },
          ], resolvedUpdate.nodes, 1, component.archetypeId);
          const start = {
            record,
            nodes: finalNodes.upsertNodes,
            tasks: [...resolvedStart.tasks, ...resolvedUpdate.tasks],
            visibility: this.createVisibilitySnapshot(key, finalNodes.nodes, now, record.transitionCount),
          };
          commitInput = { start, ...(requestId === undefined ? {} : { requestId }) };
          output = result.output;
        }

        const committed = await this.store.commitChasmUpdateWithStart(commitInput);
        if (committed.outcome === 'retry') continue;
        if (!committed.execution) {
          throw new Error(`CHASM UpdateWithStart for ${input.businessId} was recorded without an execution`);
        }
        if (committed.created) businessIdReuseReservation?.commit();
        if (committed.outcome !== 'deduplicated') this.notifyExecution(committed.execution);
        return {
          execution: committed.execution,
          created: committed.created,
          deduplicated: committed.outcome === 'deduplicated',
          ...(committed.outcome === 'deduplicated' || output === undefined ? {} : { output: output as Output }),
        };
      }

      throw new ChasmConcurrentUpdateError(lastKey);
    } finally {
      businessIdReuseReservation?.release();
    }
  }

  async deleteExecution(input: DeleteChasmExecutionInput): Promise<ChasmDeleteExecutionResult> {
    const { key } = input;
    for (let attempt = 0; attempt < 32; attempt++) {
      const current = await this.store.getChasmExecution(key);
      if (!current) return { accepted: false, scheduled: false };
      const now = input.now ?? Date.now();
      if (this.isClosed(current.state)) {
        const scheduled = await this.store.scheduleChasmDeletion(
          key,
          CHASM_DELETE_EXECUTION_TASK_TYPE_ID,
          now,
        );
        if (scheduled) return { accepted: true, scheduled: true };
        if (!await this.store.getChasmExecution(key)) return { accepted: true, scheduled: false };
        continue;
      }

      const component = this.component(current.archetypeId);
      const nodes = await this.store.listChasmNodes(key);
      const rootNode = nodes.find(node => node.path.length === 0);
      if (!rootNode || rootNode.kind !== 'component' || rootNode.typeId !== component.archetypeId ||
        rootNode.data === undefined) {
        throw new Error(`CHASM execution ${key.businessId}/${key.runId} has no valid root component`);
      }
      const transitionCount = current.transitionCount + 1;
      const context: ChasmTransitionContext = {
        namespaceId: key.namespaceId,
        businessId: key.businessId,
        runId: key.runId,
        archetypeId: key.archetypeId,
        transitionCount,
        now,
        nodes,
      };
      const state = this.deserializeState(component.definition, rootNode.data, rootNode.dataEncoding, key);
      const request: ChasmTerminateComponentRequest = input.request ?? {};
      const terminated = component.definition.terminate
        ? component.definition.terminate(state, request, context)
        : { state, lifecycleState: 'failed' as const };
      const result: ChasmComponentResult<unknown> = {
        ...terminated,
        lifecycleState: this.isClosed(terminated.lifecycleState ?? 'failed')
          ? (terminated.lifecycleState ?? 'failed')
          : 'failed',
      };
      const transition = this.createTransitionCommit(
        current,
        [],
        rootNode,
        nodes,
        component,
        result,
        now,
      );
      if (!this.isClosed(transition.record.state)) {
        transition.record.state = 'failed';
        transition.record.closeTime = now;
      }
      transition.tasks.push(this.createDeleteExecutionTask(
        key,
        transition.record.transitionCount,
        transition.nextTransitionOffset,
        now,
      ));
      if (await this.store.commitChasmTransition(transition)) {
        this.notifyExecution(key);
        return { accepted: true, scheduled: true };
      }
    }
    throw new ChasmConcurrentUpdateError(key);
  }

  async getExecution(key: ChasmExecutionKey): Promise<ChasmExecutionRecord> {
    const execution = await this.store.getChasmExecution(key);
    if (!execution) throw new ChasmExecutionNotFoundError(key);
    return execution;
  }

  async getExecutionWithVisibility(key: ChasmExecutionKey): Promise<ChasmExecutionListEntry> {
    const execution = await this.store.getChasmExecutionWithVisibility(key);
    if (!execution) throw new ChasmExecutionNotFoundError(key);
    return execution;
  }

  archetypeIds(): number[] {
    return this.registry.componentArchetypeIds();
  }

  async refreshExecutionTasks(key: ChasmExecutionKey): Promise<boolean> {
    for (let attempt = 0; attempt < 16; attempt += 1) {
      const current = await this.store.getChasmExecution(key);
      if (!current) return false;
      const now = Date.now();
      if (this.isClosed(current.state)) {
        return this.store.scheduleChasmDeletion(key, CHASM_DELETE_EXECUTION_TASK_TYPE_ID, now);
      }

      const nodes = await this.store.listChasmNodes(key);
      const rootNode = nodes.find(node => node.path.length === 0 && node.kind === 'component' &&
        node.typeId === current.archetypeId);
      if (!rootNode || rootNode.data === undefined) {
        throw new Error(`CHASM execution ${key.businessId}/${key.runId} has no valid root component`);
      }
      const component = this.component(current.archetypeId);
      const refreshTasks = component.definition.refreshTasks;
      if (!refreshTasks) return false;
      const context: ChasmTransitionContext = {
        namespaceId: current.namespaceId,
        businessId: current.businessId,
        runId: current.runId,
        archetypeId: current.archetypeId,
        transitionCount: current.transitionCount + 1,
        now,
        nodes,
      };
      const state = this.deserializeState(component.definition, rootNode.data, rootNode.dataEncoding, key);
      const result = refreshTasks(state, context);
      const transition = this.createTransitionCommit(current, [], rootNode, nodes, component, result, now);
      if (await this.store.commitChasmTransition(transition)) {
        this.notifyExecution(key);
        return true;
      }
    }
    throw new ChasmConcurrentUpdateError(key);
  }

  async listExecutions(input: ListChasmExecutionsInput): Promise<ChasmExecutionListEntry[]> {
    const filter = this.executionFilter(input);
    return this.store.listChasmExecutions(filter, input.pageSize ?? 100, input.offset ?? 0);
  }

  async listExecutionsPage(
    input: Pick<ListChasmExecutionsInput, 'namespaceId' | 'archetype' | 'startTimeBefore'>,
    pageSize: number,
    cursor?: ChasmExecutionPageCursor,
  ): Promise<ChasmExecutionPage> {
    return this.store.listChasmExecutionsPage(this.executionFilter(input), pageSize, cursor);
  }

  private executionFilter(input: ListChasmExecutionsInput): ChasmExecutionFilter {
    const component = this.component(input.archetype);
    const searchAttributeTypes = component.definition.visibility?.searchAttributeTypes ?? {};
    const now = input.now ?? Date.now();
    const visibilityQuery = input.query === undefined
      ? undefined
      : parseVisibilityQueryExpression(input.query, searchAttributeTypes, chasmSystemSearchAttributes, now);
    const filter: ChasmExecutionFilter = {
      namespaceId: input.namespaceId,
      archetypeId: component.archetypeId,
      ...(input.businessId === undefined ? {} : { businessId: input.businessId }),
      ...(input.runId === undefined ? {} : { runId: input.runId }),
      ...(input.state === undefined ? {} : { state: input.state }),
      ...(input.startTimeAfter === undefined ? {} : { startTimeAfter: input.startTimeAfter }),
      ...(input.startTimeBefore === undefined ? {} : { startTimeBefore: input.startTimeBefore }),
      ...(input.closeTimeAfter === undefined ? {} : { closeTimeAfter: input.closeTimeAfter }),
      ...(input.closeTimeBefore === undefined ? {} : { closeTimeBefore: input.closeTimeBefore }),
      ...(visibilityQuery === undefined ? {} : { visibilityQuery }),
      ...(input.orderBy === undefined ? {} : {
        orderBy: parseVisibilityOrderBy(input.orderBy, searchAttributeTypes, chasmSystemSearchAttributes),
      }),
    };
    return filter;
  }

  async visitExecutions(
    input: Pick<ListChasmExecutionsInput, 'namespaceId' | 'archetype'>,
    visitor: (entry: ChasmExecutionListEntry) => void | Promise<void>,
  ): Promise<void> {
    const component = this.component(input.archetype);
    await this.store.visitChasmExecutions({
      namespaceId: input.namespaceId,
      archetypeId: component.archetypeId,
    }, visitor);
  }

  async hasExecutions(input: Pick<ListChasmExecutionsInput, 'namespaceId' | 'archetype'>): Promise<boolean> {
    const component = this.component(input.archetype);
    return this.store.hasChasmExecutions({
      namespaceId: input.namespaceId,
      archetypeId: component.archetypeId,
    });
  }

  async countExecutions(input: Omit<ListChasmExecutionsInput, 'pageSize' | 'offset' | 'orderBy'>): Promise<number> {
    const component = this.component(input.archetype);
    const now = input.now ?? Date.now();
    const visibilityQuery = input.query === undefined
      ? undefined
      : parseVisibilityQueryExpression(
        input.query,
        component.definition.visibility?.searchAttributeTypes ?? {},
        chasmSystemSearchAttributes,
        now,
      );
    const filter: ChasmExecutionFilter = {
      namespaceId: input.namespaceId,
      archetypeId: component.archetypeId,
      ...(input.businessId === undefined ? {} : { businessId: input.businessId }),
      ...(input.runId === undefined ? {} : { runId: input.runId }),
      ...(input.state === undefined ? {} : { state: input.state }),
      ...(input.startTimeAfter === undefined ? {} : { startTimeAfter: input.startTimeAfter }),
      ...(input.startTimeBefore === undefined ? {} : { startTimeBefore: input.startTimeBefore }),
      ...(input.closeTimeAfter === undefined ? {} : { closeTimeAfter: input.closeTimeAfter }),
      ...(input.closeTimeBefore === undefined ? {} : { closeTimeBefore: input.closeTimeBefore }),
      ...(visibilityQuery === undefined ? {} : { visibilityQuery }),
    };
    return this.store.countChasmExecutions(filter);
  }

  async readComponent<State = unknown>(key: ChasmExecutionKey, path: string[] = []): Promise<State> {
    await this.getExecution(key);
    return this.readComponentState(key, path, false);
  }

  async readComponentFromExecution<State = unknown>(
    execution: ChasmExecutionRecord,
    path: string[] = [],
  ): Promise<State> {
    return this.readComponentState(execution, path, true);
  }

  private async readComponentState<State>(
    key: ChasmExecutionKey,
    path: string[],
    checkExecutionWhenNodeIsMissing: boolean,
  ): Promise<State> {
    const node = (await this.store.listChasmNodes(key)).find(candidate => this.samePath(candidate.path, path));
    const component = node?.kind === 'component' ? this.registry.componentById(node.typeId) : undefined;
    if (!node || !component || node.data === undefined) {
      if (checkExecutionWhenNodeIsMissing && !node && !await this.store.getChasmExecution(key)) {
        throw new ChasmExecutionNotFoundError(key);
      }
      throw new Error(`CHASM component state at ${JSON.stringify(path)} for ${key.businessId}/${key.runId} is unavailable`);
    }
    return this.deserializeState(component.definition, node.data, node.dataEncoding, key) as State;
  }

  async createComponentRef(key: ChasmExecutionKey, path: string[] = []): Promise<ChasmComponentRef> {
    const execution = await this.getExecution(key);
    const node = (await this.store.listChasmNodes(key)).find(candidate => this.samePath(candidate.path, path));
    if (!node || node.kind !== 'component') {
      throw new Error(`CHASM component at ${JSON.stringify(path)} for ${key.businessId}/${key.runId} was not found`);
    }
    return {
      key,
      path: [...path],
      initialTransitionCount: node.initialTransitionCount,
      lastUpdateTransitionCount: execution.transitionCount,
    };
  }

  async updateComponentFromRef<Event>(input: UpdateChasmComponentFromRefInput<Event>): Promise<ChasmExecutionRecord> {
    const consistencyLevel = input.consistencyLevel ?? 'execution-last-update';
    let key = input.reference.key;
    let expectedTransitionCount: number | undefined;
    let expectedInitialTransitionCount: number | undefined;
    if (consistencyLevel === 'execution-last-update') {
      expectedTransitionCount = input.reference.lastUpdateTransitionCount;
      expectedInitialTransitionCount = input.reference.initialTransitionCount;
    } else if (consistencyLevel === 'component-creation') {
      expectedInitialTransitionCount = input.reference.initialTransitionCount;
    } else if (consistencyLevel === 'current-run') {
      const current = await this.store.getCurrentChasmExecution(
        key.namespaceId,
        key.businessId,
        key.archetypeId,
      );
      if (!current) throw new ChasmExecutionNotFoundError(key);
      key = current;
    } else {
      throw new Error(`CHASM reference consistency level ${String(consistencyLevel)} is invalid`);
    }
    return this.updateComponent({
      key,
      path: input.reference.path,
      event: input.event,
      ...(expectedTransitionCount === undefined ? {} : { expectedTransitionCount }),
      ...(expectedInitialTransitionCount === undefined ? {} : { expectedInitialTransitionCount }),
      ...(input.now === undefined ? {} : { now: input.now }),
    });
  }

  async pollComponent<State = unknown>(
    key: ChasmExecutionKey,
    predicate: (state: State, execution: ChasmExecutionRecord) => boolean,
    options: PollChasmComponentOptions = {},
    path: string[] = [],
  ): Promise<PolledChasmComponent<State> | undefined> {
    const timeoutMs = options.timeoutMs ?? 10_000;
    const pollIntervalMs = options.pollIntervalMs ?? 1_000;
    if (!Number.isSafeInteger(timeoutMs) || timeoutMs < 0 ||
      !Number.isSafeInteger(pollIntervalMs) || pollIntervalMs < 1) {
      throw new Error('CHASM component poll timeout or interval is invalid');
    }
    const deadline = monotonicNow() + timeoutMs;
    for (;;) {
      if (options.signal?.aborted) throw this.abortError(options.signal.reason);
      const execution = await this.getExecution(key);
      const node = (await this.store.listChasmNodes(key)).find(candidate => this.samePath(candidate.path, path));
      const component = node?.kind === 'component' ? this.registry.componentById(node.typeId) : undefined;
      if (!node || !component || node.data === undefined) {
        throw new Error(`CHASM component state at ${JSON.stringify(path)} for ${key.businessId}/${key.runId} is unavailable`);
      }
      const state = this.deserializeState(component.definition, node.data, node.dataEncoding, key) as State;
      if (predicate(state, execution)) return { execution, state };
      const remaining = deadline - monotonicNow();
      if (remaining <= 0) return undefined;
      await this.waitForExecutionChange(key, Math.min(pollIntervalMs, remaining), options.signal);
    }
  }

  notifyExecution(key: ChasmExecutionKey): void {
    const waiters = this.pollWaiters.get(this.executionKey(key));
    if (!waiters) return;
    for (const wake of [...waiters]) wake();
  }

  async updateComponent<Event = unknown>(input: UpdateChasmComponentInput<Event>): Promise<ChasmExecutionRecord> {
    const current = await this.getExecution(input.key);
    if (current.state === 'completed' || current.state === 'failed') throw new ChasmExecutionClosedError(input.key);
    if (input.expectedTransitionCount !== undefined && input.expectedTransitionCount !== current.transitionCount) {
      throw new ChasmConcurrentUpdateError(input.key);
    }
    const path = input.path ?? [];
    const nodes = await this.store.listChasmNodes(input.key);
    const currentNode = nodes.find(node => this.samePath(node.path, path));
    const component = currentNode?.kind === 'component' ? this.registry.componentById(currentNode.typeId) : undefined;
    if (!currentNode || !component || currentNode.data === undefined) {
      throw new Error(`CHASM component state at ${JSON.stringify(path)} for ${input.key.businessId}/${input.key.runId} is unavailable`);
    }
    if (input.expectedInitialTransitionCount !== undefined &&
      input.expectedInitialTransitionCount !== currentNode.initialTransitionCount) {
      throw new ChasmConcurrentUpdateError(input.key);
    }
    const now = input.now ?? Date.now();
    const nextTransitionCount = current.transitionCount + 1;
    const context: ChasmTransitionContext = {
      namespaceId: current.namespaceId,
      businessId: current.businessId,
      runId: current.runId,
      archetypeId: current.archetypeId,
      transitionCount: nextTransitionCount,
      now,
      nodes,
    };
    const state = this.deserializeState(component.definition, currentNode.data, currentNode.dataEncoding, current);
    const result = component.definition.transition(state, input.event, context);
    const transition = this.createTransitionCommit(current, path, currentNode, nodes, component, result, now);
    const committed = await this.store.commitChasmTransition(transition);
    if (!committed) throw new ChasmConcurrentUpdateError(input.key);
    this.notifyExecution(input.key);
    return transition.record;
  }

  private createTransitionCommit(
    current: ChasmExecutionRecord,
    path: string[],
    currentNode: ChasmNodeRecord,
    nodes: ChasmNodeRecord[],
    component: RegisteredChasmComponent,
    result: ChasmComponentResult<unknown>,
    now: number,
  ) {
    const nextTransitionCount = current.transitionCount + 1;
    const resolved = this.resolveTasks(component, current, path, result, nextTransitionCount, now, nodes);
    const lifecycleState = path.length === 0 ? resolved.lifecycleState ?? current.state : current.state;
    const encodedState = this.serializeState(component.definition, resolved.state);
    const record: ChasmExecutionRecord = {
      ...current,
      state: lifecycleState,
      transitionCount: nextTransitionCount,
      lastUpdateTime: now,
      data: new TextEncoder().encode('{}'),
      dataEncoding: 'json/plain',
    };
    if (this.isClosed(lifecycleState)) record.closeTime = current.closeTime ?? now;
    else delete record.closeTime;
    const updatedNode: ChasmNodeRecord = {
      ...currentNode,
      lastUpdateTransitionCount: nextTransitionCount,
      data: encodedState.data,
      dataEncoding: encodedState.encoding,
    };
    const updatedNodes = nodes.map(node => this.samePath(node.path, path) ? updatedNode : node);
    const nodeChanges = this.applyNodeMutations(current, updatedNodes, resolved.nodes,
      nextTransitionCount, this.component(current.archetypeId).archetypeId);
    return {
      record,
      expectedTransitionCount: current.transitionCount,
      upsertNodes: nodeChanges.upsertNodes,
      deleteNodePaths: nodeChanges.deleteNodePaths,
      tasks: resolved.tasks,
      visibility: this.createVisibilitySnapshot(current, nodeChanges.nodes, now, nextTransitionCount),
      nextTransitionOffset: resolved.nextTransitionOffset,
    };
  }

  private createVisibilitySnapshot(
    key: ChasmExecutionKey,
    nodes: readonly ChasmNodeRecord[],
    now: number,
    transitionCount: number,
  ): ChasmVisibilitySnapshot {
    const root = nodes.find(node => node.path.length === 0 && node.kind === 'component' && node.typeId === key.archetypeId);
    if (!root || root.data === undefined) {
      throw new Error(`CHASM root component state for ${key.businessId}/${key.runId} is unavailable`);
    }
    const component = this.component(key.archetypeId);
    const visibility = component.definition.visibility;
    if (!visibility) return { searchAttributes: {}, searchAttributeTypes: {} };
    const context: ChasmTransitionContext = {
      namespaceId: key.namespaceId,
      businessId: key.businessId,
      runId: key.runId,
      archetypeId: key.archetypeId,
      transitionCount,
      now,
      nodes,
    };
    const state = this.deserializeState(component.definition, root.data, root.dataEncoding, key);
    const searchAttributes = visibility.getSearchAttributes(state, context);
    if (!searchAttributes || typeof searchAttributes !== 'object' || Array.isArray(searchAttributes)) {
      throw new Error('CHASM visibility search attributes must be an object');
    }
    for (const [name, value] of Object.entries(searchAttributes)) {
      const type = Object.hasOwn(visibility.searchAttributeTypes, name) ? visibility.searchAttributeTypes[name] : undefined;
      if (type === undefined) throw new Error(`CHASM visibility returned unregistered search attribute ${name}`);
      normalizeChasmVisibilityValues(type, value);
    }
    const memo = visibility.getMemo?.(state, context);
    if (memo !== undefined && !(memo instanceof Uint8Array)) {
      throw new Error('CHASM visibility memo must be a Uint8Array');
    }
    return {
      searchAttributes: { ...searchAttributes },
      searchAttributeTypes: { ...visibility.searchAttributeTypes },
      ...(memo === undefined ? {} : { memo: Uint8Array.from(memo) }),
    };
  }

  private createDeleteExecutionTask(
    key: ChasmExecutionKey,
    transitionCount: number,
    transitionOffset: number,
    now: number,
  ): ChasmTaskRecord {
    return {
      id: randomUUID(),
      ...key,
      path: [],
      taskTypeId: CHASM_DELETE_EXECUTION_TASK_TYPE_ID,
      kind: 'system',
      destination: 'chasm.delete-execution',
      scheduledTime: now,
      availableAt: now,
      transitionCount,
      transitionOffset,
      state: 'queued',
      attempt: 0,
      data: new TextEncoder().encode('{}'),
      dataEncoding: 'json/plain',
    };
  }

  private component(archetype: string | number): RegisteredChasmComponent {
    const component = typeof archetype === 'number'
      ? this.registry.componentById(archetype)
      : this.registry.componentByName(archetype);
    if (!component) throw new Error(`CHASM archetype ${String(archetype)} is not registered`);
    return component;
  }

  private serializeState(
    definition: ChasmComponentDefinition,
    state: unknown,
  ): { data: Uint8Array; encoding: string } {
    if (definition.serializeState) return definition.serializeState(state);
    const serialized = JSON.stringify(state);
    if (serialized === undefined) throw new Error('CHASM state must be JSON serializable or provide serializeState');
    return { data: new TextEncoder().encode(serialized), encoding: 'json/plain' };
  }

  private deserializeState(
    definition: ChasmComponentDefinition,
    data: Uint8Array,
    encoding: string,
    key: ChasmExecutionKey,
  ): unknown {
    if (definition.deserializeState) return definition.deserializeState(data, encoding, key);
    if (encoding !== 'json/plain') throw new Error(`CHASM state encoding ${encoding} requires deserializeState`);
    return JSON.parse(new TextDecoder().decode(data)) as unknown;
  }

  async processClaimedTask(
    task: ChasmTaskRecord,
    leaseOwner: string,
    now = Date.now(),
    signal?: AbortSignal,
  ): Promise<boolean> {
    if (task.taskTypeId === CHASM_DELETE_EXECUTION_TASK_TYPE_ID) {
      if (task.kind !== 'system') throw new Error('CHASM delete execution task has an invalid kind');
      return this.store.deleteChasmExecution(task.id, leaseOwner, task.attempt, CHASM_DELETE_EXECUTION_TASK_TYPE_ID);
    }
    if (task.kind === 'system') throw new Error(`CHASM system task type ${task.taskTypeId} is not registered`);
    const key: ChasmExecutionKey = {
      namespaceId: task.namespaceId,
      businessId: task.businessId,
      runId: task.runId,
      archetypeId: task.archetypeId,
    };
    const execution = await this.store.getChasmExecution(key);
    if (!execution) return this.store.completeChasmTask(task.id, leaseOwner, task.attempt);
    const nodes = await this.store.listChasmNodes(key);
    const componentNode = nodes.find(node => this.samePath(node.path, task.path));
    if (!componentNode || componentNode.kind !== 'component' || componentNode.data === undefined ||
      task.transitionCount < componentNode.initialTransitionCount) {
      return this.store.completeChasmTask(task.id, leaseOwner, task.attempt);
    }
    const component = this.component(componentNode.typeId);
    const definition = this.registry.taskById(task.taskTypeId);
    if (!definition) {
      throw new Error(`CHASM task type ${task.taskTypeId} is not registered with matching kind ${task.kind}`);
    }
    if (definition.libraryName !== component.libraryName || definition.definition.kind !== task.kind) {
      return this.store.completeChasmTask(task.id, leaseOwner, task.attempt);
    }
    if (this.isClosed(execution.state) && task.kind === 'pure') {
      return this.store.completeChasmTask(task.id, leaseOwner, task.attempt);
    }
    const state = this.deserializeState(component.definition, componentNode.data, componentNode.dataEncoding, key);
    const taskContext: ChasmTaskContext = {
      key,
      componentRef: {
        key,
        path: [...task.path],
        initialTransitionCount: componentNode.initialTransitionCount,
        lastUpdateTransitionCount: execution.transitionCount,
      },
      task,
      state,
      nodes,
      now,
      idempotencyKey: task.id,
      ...(signal ? { signal } : {}),
    };
    if (definition.definition.validate && !definition.definition.validate(taskContext)) {
      return this.store.completeChasmTask(task.id, leaseOwner, task.attempt);
    }
    if (task.kind === 'side-effect') {
      await definition.definition.executeSideEffect!(taskContext);
      // The lease was lost while the side effect ran; the task now belongs to another worker.
      if (signal?.aborted) return false;
      return this.store.completeChasmTask(task.id, leaseOwner, task.attempt);
    }
    if (signal?.aborted) return false;

    const result = definition.definition.executePure!(taskContext);
    const nextTransitionCount = execution.transitionCount + 1;
    const resolved = this.resolveTasks(component, key, task.path, result, nextTransitionCount, now, nodes);
    const lifecycleState = task.path.length === 0 ? resolved.lifecycleState ?? execution.state : execution.state;
    const encodedState = this.serializeState(component.definition, resolved.state);
    const record: ChasmExecutionRecord = {
      ...execution,
      state: lifecycleState,
      transitionCount: nextTransitionCount,
      lastUpdateTime: now,
      ...(this.isClosed(lifecycleState) ? { closeTime: now } : {}),
      data: new TextEncoder().encode('{}'),
      dataEncoding: 'json/plain',
    };
    const updatedComponentNode: ChasmNodeRecord = {
      ...componentNode,
      lastUpdateTransitionCount: nextTransitionCount,
      data: encodedState.data,
      dataEncoding: encodedState.encoding,
    };
    const updatedNodes = nodes.map(node => this.samePath(node.path, task.path) ? updatedComponentNode : node);
    const nodeChanges = this.applyNodeMutations(key, updatedNodes, resolved.nodes,
      nextTransitionCount, execution.archetypeId);
    const committed = await this.store.commitChasmTransition({
      record,
      expectedTransitionCount: execution.transitionCount,
      upsertNodes: nodeChanges.upsertNodes,
      deleteNodePaths: nodeChanges.deleteNodePaths,
      tasks: resolved.tasks,
      completedTask: { id: task.id, leaseOwner, attempt: task.attempt },
      visibility: this.createVisibilitySnapshot(key, nodeChanges.nodes, now, nextTransitionCount),
    });
    if (committed) this.notifyExecution(key);
    return committed;
  }

  private resolveTasks(
    component: RegisteredChasmComponent,
    key: ChasmExecutionKey,
    path: string[],
    result: ChasmComponentResult<unknown>,
    transitionCount: number,
    now: number,
    nodes: readonly ChasmNodeRecord[],
    initialTransitionOffset = 0,
  ): ResolvedChasmTransition {
    const pending = [...(result.tasks ?? [])];
    const persisted: ChasmTaskRecord[] = [];
    let state = result.state;
    let lifecycleState = result.lifecycleState;
    const nodeMutations = [...(result.nodes ?? [])];
    let transitionOffset = initialTransitionOffset;
    let processed = 0;
    while (pending.length > 0) {
      if (++processed > 10_000) throw new Error('CHASM transition scheduled more than 10000 tasks');
      const requested = pending.shift()!;
      const task = this.registry.taskForComponent(component, requested.type);
      if (!task) throw new Error(`CHASM task ${requested.type} is not registered for ${component.fullyQualifiedName}`);
      const record = this.createTaskRecord(key, path, requested, task.taskTypeId, task.definition.kind,
        transitionCount, transitionOffset++, now);
      if (task.definition.kind === 'pure' && requested.scheduledTime === undefined) {
        const taskContext: ChasmTaskContext = {
          key,
          componentRef: this.taskComponentRef(key, requested.path ?? path, transitionCount, nodes),
          task: record,
          state,
          nodes,
          now,
          idempotencyKey: record.id,
        };
        if (!task.definition.validate || task.definition.validate(taskContext)) {
          const next = task.definition.executePure!({ ...taskContext, state });
          state = next.state;
          lifecycleState = next.lifecycleState ?? lifecycleState;
          nodeMutations.push(...(next.nodes ?? []));
          pending.push(...(next.tasks ?? []));
        }
        continue;
      }
      persisted.push(record);
    }
    return {
      state,
      ...(result.output === undefined ? {} : { output: result.output }),
      ...(lifecycleState === undefined ? {} : { lifecycleState }),
      tasks: persisted,
      nodes: nodeMutations,
      nextTransitionOffset: transitionOffset,
    };
  }

  private createTaskRecord(
    key: ChasmExecutionKey,
    componentPath: string[],
    requested: ChasmScheduledTask,
    taskTypeId: number,
    kind: ChasmTaskKind,
    transitionCount: number,
    transitionOffset: number,
    now: number,
  ): ChasmTaskRecord {
    const scheduledTime = requested.scheduledTime;
    return {
        id: randomUUID(),
        ...key,
        path: requested.path ?? componentPath,
        taskTypeId,
        kind,
        destination: requested.destination ?? '',
        ...(scheduledTime === undefined ? {} : { scheduledTime }),
        availableAt: scheduledTime ?? now,
        transitionCount,
        transitionOffset,
        state: 'queued',
        attempt: 0,
        ...(requested.data === undefined ? {} : { data: requested.data }),
        dataEncoding: requested.dataEncoding ?? '',
      };
  }

  private taskComponentRef(
    key: ChasmExecutionKey,
    path: string[],
    transitionCount: number,
    nodes: readonly ChasmNodeRecord[],
  ): ChasmComponentRef {
    const node = nodes.find(candidate => this.samePath(candidate.path, path));
    return {
      key,
      path: [...path],
      initialTransitionCount: node?.initialTransitionCount ?? transitionCount,
      lastUpdateTransitionCount: transitionCount,
    };
  }

  private applyNodeMutations(
    key: ChasmExecutionKey,
    existingNodes: ChasmNodeRecord[],
    mutations: ChasmNodeMutation[],
    transitionCount: number,
    rootTypeId: number,
  ): ResolvedNodeMutations {
    const byPath = new Map(existingNodes.map(node => [this.pathKey(node.path), node]));
    const originalPaths = new Map(existingNodes.map(node => [this.pathKey(node.path), node.path]));
    for (const mutation of mutations) {
      this.validateComponentPath(mutation.path, false);
      const pathKey = this.pathKey(mutation.path);
      const previous = byPath.get(pathKey);
      if (mutation.operation === 'delete') {
        if (previous) this.deleteSubtree(byPath, mutation.path);
        continue;
      }

      let nextNode: ChasmNodeRecord;
      if (mutation.operation === 'upsert-component') {
        const childComponent = this.component(mutation.component);
        const encoded = this.serializeState(childComponent.definition, mutation.state);
        nextNode = {
          ...key,
          path: [...mutation.path],
          typeId: childComponent.archetypeId,
          kind: 'component',
          initialTransitionCount: previous?.kind === 'component' && previous.typeId === childComponent.archetypeId
            ? previous.initialTransitionCount : transitionCount,
          lastUpdateTransitionCount: transitionCount,
          metadata: mutation.metadata ?? new TextEncoder().encode(JSON.stringify({ type: childComponent.fullyQualifiedName })),
          metadataEncoding: mutation.metadataEncoding ?? 'json/plain',
          data: encoded.data,
          dataEncoding: encoded.encoding,
        };
      } else {
        if (!Number.isSafeInteger(mutation.typeId) || mutation.typeId <= 0 || mutation.typeId > 0xffff_ffff) {
          throw new Error(`CHASM node type ID ${mutation.typeId} is invalid`);
        }
        nextNode = {
          ...key,
          path: [...mutation.path],
          typeId: mutation.typeId,
          kind: mutation.kind,
          initialTransitionCount: previous?.kind === mutation.kind && previous.typeId === mutation.typeId
            ? previous.initialTransitionCount : transitionCount,
          lastUpdateTransitionCount: transitionCount,
          metadata: mutation.metadata ?? new TextEncoder().encode('{}'),
          metadataEncoding: mutation.metadataEncoding ?? 'json/plain',
          ...(mutation.data === undefined ? {} : { data: mutation.data }),
          dataEncoding: mutation.dataEncoding ?? '',
        };
      }
      if (previous && (previous.kind !== nextNode.kind || previous.typeId !== nextNode.typeId)) {
        this.deleteDescendants(byPath, mutation.path);
      }
      if (nextNode.kind === 'data' || nextNode.kind === 'pointer') this.deleteDescendants(byPath, mutation.path);
      byPath.set(pathKey, nextNode);
    }

    const root = byPath.get(this.pathKey([]));
    if (!root || root.kind !== 'component' || root.typeId !== rootTypeId) {
      throw new Error('CHASM transitions must preserve the root component node');
    }
    for (const node of byPath.values()) {
      if (node.path.length === 0) continue;
      const parent = byPath.get(this.pathKey(node.path.slice(0, -1)));
      if (!parent || (parent.kind !== 'component' && parent.kind !== 'collection')) {
        throw new Error(`CHASM node ${JSON.stringify(node.path)} must have a component or collection parent`);
      }
    }

    const upsertNodes = [...byPath.values()]
      .filter(node => node.lastUpdateTransitionCount === transitionCount)
      .sort((left, right) => left.path.length - right.path.length ||
        compareStringsOrdinal(this.pathKey(left.path), this.pathKey(right.path)));
    const deleteNodePaths = [...originalPaths.entries()]
      .filter(([pathKey]) => !byPath.has(pathKey))
      .map(([, path]) => path);
    return { nodes: [...byPath.values()], upsertNodes, deleteNodePaths };
  }

  private deleteSubtree(nodes: Map<string, ChasmNodeRecord>, path: string[]): void {
    this.deleteDescendants(nodes, path);
    nodes.delete(this.pathKey(path));
  }

  private deleteDescendants(nodes: Map<string, ChasmNodeRecord>, path: string[]): void {
    for (const [key, node] of nodes) {
      if (node.path.length > path.length && this.isPathPrefix(path, node.path)) nodes.delete(key);
    }
  }

  private validateComponentPath(path: string[], allowRoot: boolean): void {
    if ((!allowRoot && path.length === 0) || path.length > 100 || path.some(segment => !segment)) {
      throw new Error(`CHASM component path ${JSON.stringify(path)} is invalid`);
    }
  }

  private samePath(left: string[], right: string[]): boolean {
    return left.length === right.length && left.every((segment, index) => segment === right[index]);
  }

  private pathKey(path: string[]): string {
    return JSON.stringify(path);
  }

  private isPathPrefix(prefix: string[], path: string[]): boolean {
    return prefix.length <= path.length && prefix.every((segment, index) => segment === path[index]);
  }

  private executionKey(key: ChasmExecutionKey): string {
    return JSON.stringify([key.namespaceId, key.businessId, key.archetypeId, key.runId]);
  }

  private waitForExecutionChange(key: ChasmExecutionKey, timeoutMs: number, signal?: AbortSignal): Promise<void> {
    return new Promise((resolve, reject) => {
      const executionKey = this.executionKey(key);
      let waiters = this.pollWaiters.get(executionKey);
      if (!waiters) {
        waiters = new Set();
        this.pollWaiters.set(executionKey, waiters);
      }
      let settled = false;
      const cleanup = (): void => {
        timer.clear();
        signal?.removeEventListener('abort', onAbort);
        waiters!.delete(wake);
        if (waiters!.size === 0) this.pollWaiters.delete(executionKey);
      };
      const finish = (): void => {
        if (settled) return;
        settled = true;
        cleanup();
        resolve();
      };
      const onAbort = (): void => {
        if (settled) return;
        settled = true;
        cleanup();
        reject(this.abortError(signal?.reason));
      };
      const wake = (): void => finish();
      const timer = scheduleTimeout(finish, timeoutMs);
      waiters!.add(wake);
      if (signal?.aborted) onAbort();
      else signal?.addEventListener('abort', onAbort, { once: true });
    });
  }

  private abortError(reason: unknown): Error {
    const error = reason instanceof Error ? reason : new Error('CHASM component poll was aborted');
    error.name = 'AbortError';
    return error;
  }

  private async reserveBusinessIdReuse(
    namespaceId: string,
    businessId: string,
    archetype: string | number,
  ): Promise<BusinessIdReuseReservation | undefined> {
    if (!this.businessIdReuseLimiter) return undefined;
    const namespace = await this.store.getNamespaceById(namespaceId);
    return this.businessIdReuseLimiter.reserve(
      namespaceId,
      namespace?.name ?? namespaceId,
      businessId,
      archetype,
    );
  }

  private isClosed(state: ChasmLifecycleState): boolean {
    return state === 'completed' || state === 'failed';
  }
}
