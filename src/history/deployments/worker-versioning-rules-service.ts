import type { temporal as Temporal } from '@temporalio/proto';
import { status } from '@grpc/grpc-js';
import { temporal } from '../../temporal-proto.js';
import type { NamespaceRecord, WorkflowFilter, WorkflowListCursor, WorkflowRecord } from '../../domain.js';
import type { NativeAsyncEventStore } from '../../persistence/store.js';
import { type ApiRequest, RpcError } from '../../transport/grpc.js';
import { eventAttributes, EventType, timestamp } from '../events.js';
import { historyEventType, required, workflowKey } from '../workflow-service-helpers.js';
import type { WorkflowTaskCompletionPaginationConfigProvider } from '../workflow-task-completion-pagination.js';
import {
  assertVersioningConflictToken,
  versioningAssignmentRuleIsUnconditional,
  versioningConflictToken,
  versioningOperation,
  workerVersioningRuleBuildIds,
} from './worker-deployment-records.js';

const workerReachabilityReadConcurrency = 16;

async function mapLimit<T, R>(
  values: readonly T[],
  operation: (value: T, index: number) => Promise<R>,
): Promise<R[]> {
  const results = new Array<R>(values.length);
  let firstError: unknown;
  let hasError = false;
  for (let offset = 0; offset < values.length; offset += workerReachabilityReadConcurrency) {
    const batch = values.slice(offset, offset + workerReachabilityReadConcurrency);
    const settled = await Promise.allSettled(batch.map((value, index) =>
      Promise.resolve().then(() => operation(value, offset + index))));
    for (let index = 0; index < settled.length; index += 1) {
      const result = settled[index]!;
      if (result.status === 'rejected') {
        if (!hasError) firstError = result.reason;
        hasError = true;
      } else {
        results[offset + index] = result.value;
      }
    }
  }
  if (hasError) throw firstError;
  return results;
}

/** The History-store operations the legacy worker-versioning subsystem uses. */
export type WorkerVersioningRulesStore = Pick<NativeAsyncEventStore,
  | 'getWorkerBuildIdCompatibility'
  | 'getWorkerVersioningRules'
  | 'listArchivedWorkflowsPage'
  | 'listHistory'
  | 'listWorkerBuildIdPollers'
  | 'listWorkerBuildIdTaskQueues'
  | 'listWorkerBuildIdVersioningTaskQueues'
  | 'listWorkflowsPage'
  | 'mutateWorkerBuildIdCompatibility'
  | 'updateWorkerVersioningRules'
>;

/** What the legacy worker-versioning subsystem needs from the rest of the History service. */
export interface WorkerVersioningRulesServiceDependencies {
  readonly store: WorkerVersioningRulesStore;
  readonly config: Pick<WorkflowTaskCompletionPaginationConfigProvider,
    | 'assignmentRuleLimitPerQueueForNamespace'
    | 'reachabilityQueryBuildIdLimit'
    | 'reachabilityTaskQueueScanLimit'
    | 'redirectRuleLimitPerQueueForNamespace'
    | 'redirectRuleMaxUpstreamBuildIdsPerQueueForNamespace'
    | 'taskQueuesPerBuildIdLimitForNamespace'
    | 'versionBuildIdLimitPerQueueForNamespace'
    | 'versionCompatibleSetLimitPerQueueForNamespace'
    | 'workerBuildIdSizeLimit'
  >;
  getNamespaceAsync(namespace: unknown): Promise<NamespaceRecord>;
  /** Dispatch-time build-ID resolution, shared with task dispatch in `TemporalWorkflowService`. */
  legacyBuildIdCanReceiveTaskAsync(namespaceId: string, taskQueue: string, assignedBuildId: string, workerBuildId: string): Promise<boolean>;
  workflowAssignedBuildIdAsync(namespaceId: string, taskQueue: string, history: Uint8Array[]): Promise<string>;
  assignmentRuleBuildIdAsync(namespaceId: string, taskQueue: string, runId: string): Promise<string>;
}

/**
 * The legacy (build-ID based) worker-versioning subsystem of the History service: the
 * UpdateWorkerBuildIdCompatibility / GetWorkerBuildIdCompatibility (version sets) and
 * UpdateWorkerVersioningRules / GetWorkerVersioningRules (assignment and compatible-redirect rules)
 * RPCs, and GetWorkerTaskReachability, which answers whether a build ID can still receive new or
 * existing workflows on a task queue.
 *
 * Invariants:
 * - Build IDs are non-empty and at most `workerBuildIdSizeLimit` bytes; a build ID newly referenced
 *   by a task queue's version sets or rules may be mapped to at most `taskQueuesPerBuildIdLimit`
 *   task queues, and version sets, assignment rules and redirect rules are capped per task queue.
 * - Rule updates are optimistic: the request's conflict token must equal the stored rules' version,
 *   and every accepted update bumps it (compare-and-set in the store).
 * - Replacing or deleting an assignment rule must leave an unconditional one unless `force` is set;
 *   compatible-redirect rules have unique sources and may not form cycles or chains longer than the
 *   upstream build-ID limit.
 */
export class WorkerVersioningRulesService {
  constructor(private readonly deps: WorkerVersioningRulesServiceDependencies) {}

  workerBuildId(value: unknown, label: string): string {
    const buildId = required(value, label);
    const limit = this.deps.config.workerBuildIdSizeLimit();
    if (Buffer.byteLength(buildId, 'utf8') > limit) {
      throw new RpcError(status.INVALID_ARGUMENT, `${label} must be no more than ${limit} bytes`);
    }
    return buildId;
  }

  private async assertWorkerBuildIdTaskQueueLimit(
    namespaceId: string,
    namespaceName: string,
    taskQueue: string,
    buildIds: Iterable<string>,
  ): Promise<void> {
    const limit = this.deps.config
      .taskQueuesPerBuildIdLimitForNamespace(namespaceName);
    for (const buildId of new Set(buildIds)) {
      const taskQueues = await this.deps.store.listWorkerBuildIdVersioningTaskQueues(namespaceId, buildId);
      if (!taskQueues.includes(taskQueue) && taskQueues.length >= limit) {
        throw new RpcError(status.FAILED_PRECONDITION,
          `Build ID ${buildId} is mapped to the maximum number of task queues (${limit})`);
      }
    }
  }

  async updateWorkerBuildIdCompatibility(request: ApiRequest<Temporal.api.workflowservice.v1.IUpdateWorkerBuildIdCompatibilityRequest>): Promise<unknown> {
    const namespace = await this.deps.getNamespaceAsync(request.namespace);
    const taskQueue = required(request.taskQueue, 'taskQueue');
    const operation = versioningOperation(request, [
      'addNewBuildIdInNewDefaultSet', 'addNewCompatibleBuildId', 'promoteSetByBuildId',
      'promoteBuildIdWithinSet', 'mergeSets',
    ]);
    const addedBuildId = operation === 'addNewBuildIdInNewDefaultSet'
      ? this.workerBuildId(request.addNewBuildIdInNewDefaultSet, 'addNewBuildIdInNewDefaultSet')
      : operation === 'addNewCompatibleBuildId'
        ? this.workerBuildId(request.addNewCompatibleBuildId?.newBuildId,
          'addNewCompatibleBuildId.newBuildId')
        : undefined;
    const existingCompatibleBuildId = operation === 'addNewCompatibleBuildId'
      ? this.workerBuildId(request.addNewCompatibleBuildId?.existingCompatibleBuildId,
        'addNewCompatibleBuildId.existingCompatibleBuildId')
      : undefined;
    if (addedBuildId) {
      const currentSets = await this.deps.store.getWorkerBuildIdCompatibility(namespace.id, taskQueue);
      if (existingCompatibleBuildId !== undefined && addedBuildId === existingCompatibleBuildId) {
        throw new RpcError(status.INVALID_ARGUMENT, 'A build ID cannot be declared compatible with itself');
      }
      if (currentSets.some(set => set.includes(addedBuildId))) {
        throw new RpcError(status.ALREADY_EXISTS, `Build ID ${addedBuildId} is already registered`);
      }
      if (existingCompatibleBuildId !== undefined && !currentSets.some(set => set.includes(existingCompatibleBuildId))) {
        throw new RpcError(status.NOT_FOUND, `Compatible Build ID ${existingCompatibleBuildId} was not found`);
      }
      await this.assertWorkerBuildIdTaskQueueLimit(namespace.id, namespace.name, taskQueue, [addedBuildId]);
    }
    const setLimit = this.deps.config
      .versionCompatibleSetLimitPerQueueForNamespace(namespace.name);
    const buildIdLimit = this.deps.config
      .versionBuildIdLimitPerQueueForNamespace(namespace.name);
    await this.deps.store.mutateWorkerBuildIdCompatibility(namespace.id, taskQueue, currentSets => {
      const sets = currentSets.map(set => [...set]);
      const setContaining = (buildId: string): number => sets.findIndex(set => set.includes(buildId));
      if (operation === 'addNewBuildIdInNewDefaultSet') {
        const buildId = addedBuildId!;
        if (setContaining(buildId) >= 0) throw new RpcError(status.ALREADY_EXISTS, `Build ID ${buildId} is already registered`);
        sets.unshift([buildId]);
      } else if (operation === 'addNewCompatibleBuildId') {
        // Set: its newBuildId was read into addedBuildId above.
        const update = request.addNewCompatibleBuildId!;
        const buildId = addedBuildId!;
        const existingBuildId = existingCompatibleBuildId!;
        if (buildId === existingBuildId) {
          throw new RpcError(status.INVALID_ARGUMENT, 'A build ID cannot be declared compatible with itself');
        }
        if (setContaining(buildId) >= 0) throw new RpcError(status.ALREADY_EXISTS, `Build ID ${buildId} is already registered`);
        const targetSet = setContaining(existingBuildId);
        if (targetSet < 0) throw new RpcError(status.NOT_FOUND, `Compatible Build ID ${existingBuildId} was not found`);
        if (update.makeSetDefault) {
          sets[targetSet]!.unshift(buildId);
          if (targetSet > 0) sets.unshift(...sets.splice(targetSet, 1));
        } else {
          sets[targetSet]!.push(buildId);
        }
      } else if (operation === 'promoteSetByBuildId') {
        const buildId = this.workerBuildId(request.promoteSetByBuildId, 'promoteSetByBuildId');
        const targetSet = setContaining(buildId);
        if (targetSet < 0) throw new RpcError(status.NOT_FOUND, `Build ID ${buildId} was not found`);
        sets.unshift(...sets.splice(targetSet, 1));
      } else if (operation === 'promoteBuildIdWithinSet') {
        const buildId = this.workerBuildId(request.promoteBuildIdWithinSet, 'promoteBuildIdWithinSet');
        const targetSet = setContaining(buildId);
        if (targetSet < 0) throw new RpcError(status.NOT_FOUND, `Build ID ${buildId} was not found`);
        sets[targetSet]!.unshift(...sets[targetSet]!.splice(sets[targetSet]!.indexOf(buildId), 1));
      } else {
        const merge = request.mergeSets;
        const primaryBuildId = this.workerBuildId(merge?.primarySetBuildId, 'mergeSets.primarySetBuildId');
        const secondaryBuildId = this.workerBuildId(merge?.secondarySetBuildId, 'mergeSets.secondarySetBuildId');
        const primaryIndex = setContaining(primaryBuildId);
        const secondaryIndex = setContaining(secondaryBuildId);
        if (primaryIndex < 0 || secondaryIndex < 0) {
          throw new RpcError(status.NOT_FOUND, 'Both compatible version sets must exist');
        }
        if (primaryIndex === secondaryIndex) {
          throw new RpcError(status.FAILED_PRECONDITION, 'The two Build IDs already belong to the same set');
        }
        const primarySet = sets[primaryIndex]!;
        for (const buildId of sets[secondaryIndex]!) if (!primarySet.includes(buildId)) primarySet.push(buildId);
        sets.splice(secondaryIndex, 1);
        sets.unshift(...sets.splice(setContaining(primaryBuildId), 1));
      }
      const buildCount = sets.reduce((sum, set) => sum + set.length, 0);
      if (sets.length > setLimit || buildCount > buildIdLimit) {
        throw new RpcError(status.FAILED_PRECONDITION,
          `Worker Build ID compatibility limits were exceeded (sets: ${setLimit}, Build IDs: ${buildIdLimit})`);
      }
      return sets;
    }, Date.now());
    return {};
  }

  async getWorkerBuildIdCompatibility(request: ApiRequest<Temporal.api.workflowservice.v1.IGetWorkerBuildIdCompatibilityRequest>): Promise<unknown> {
    const namespace = await this.deps.getNamespaceAsync(request.namespace);
    const taskQueue = required(request.taskQueue, 'taskQueue');
    const maxSets = Number(request.maxSets ?? 0);
    if (!Number.isInteger(maxSets) || maxSets < 0) throw new RpcError(status.INVALID_ARGUMENT, 'maxSets must be a non-negative integer');
    const sets = await this.deps.store.getWorkerBuildIdCompatibility(namespace.id, taskQueue);
    const selected = maxSets > 0 ? sets.slice(0, maxSets) : sets;
    return { majorVersionSets: selected.map(buildIds => ({ buildIds })) };
  }

  private timestampedVersioningRule(value: unknown, label: string, now: number): Record<string, unknown> {
    if (!value || typeof value !== 'object' || Array.isArray(value)) {
      throw new RpcError(status.INVALID_ARGUMENT, `${label} is required`);
    }
    const rule = { ...(value as Record<string, unknown>) };
    rule.targetBuildId = this.workerBuildId(rule.targetBuildId, `${label}.targetBuildId`);
    if (rule.percentageRamp !== undefined && rule.percentageRamp !== null) {
      const ramp = rule.percentageRamp as Record<string, unknown>;
      const percentage = Number(ramp.rampPercentage);
      if (!Number.isFinite(percentage) || percentage < 0 || percentage > 100) {
        throw new RpcError(status.INVALID_ARGUMENT, `${label}.percentageRamp.rampPercentage must be between 0 and 100`);
      }
      rule.percentageRamp = { ...ramp, rampPercentage: percentage };
    }
    return { rule, createTime: timestamp(now) };
  }

  private assertCompatibleRedirectRules(
    entries: Array<Record<string, unknown>>,
    maximumUpstreamBuildIds: number,
  ): void {
    const redirects = new Map<string, string>();
    for (const entry of entries) {
      const rule = entry.rule as Record<string, unknown> | undefined;
      const source = this.workerBuildId(rule?.sourceBuildId, 'compatibleRedirectRule.sourceBuildId');
      const target = this.workerBuildId(rule?.targetBuildId, 'compatibleRedirectRule.targetBuildId');
      if (source === target || redirects.has(source)) {
        throw new RpcError(status.INVALID_ARGUMENT, 'Redirect rules require unique source Build IDs different from their targets');
      }
      redirects.set(source, target);
    }
    for (const source of redirects.keys()) {
      const visited = new Set<string>();
      let current = source;
      for (let depth = 0; redirects.has(current); depth++) {
        if (depth >= maximumUpstreamBuildIds || visited.has(current)) {
          throw new RpcError(status.INVALID_ARGUMENT,
            `Compatible Build ID redirect rules cannot contain cycles or chains longer than ${maximumUpstreamBuildIds}`);
        }
        visited.add(current);
        current = redirects.get(current)!;
      }
    }
  }

  async updateWorkerVersioningRules(request: ApiRequest<Temporal.api.workflowservice.v1.IUpdateWorkerVersioningRulesRequest>): Promise<unknown> {
    const namespace = await this.deps.getNamespaceAsync(request.namespace);
    const taskQueue = required(request.taskQueue, 'taskQueue');
    const current = await this.deps.store.getWorkerVersioningRules(namespace.id, taskQueue);
    assertVersioningConflictToken(request.conflictToken as Uint8Array | undefined, current.conflictVersion);
    const assignmentRules = current.assignmentRules.map(entry => ({ ...entry }));
    const compatibleRedirectRules = current.compatibleRedirectRules.map(entry => ({ ...entry }));
    const existingBuildIds = workerVersioningRuleBuildIds(assignmentRules, compatibleRedirectRules);
    const operation = versioningOperation(request, [
      'insertAssignmentRule', 'replaceAssignmentRule', 'deleteAssignmentRule',
      'addCompatibleRedirectRule', 'replaceCompatibleRedirectRule',
      'deleteCompatibleRedirectRule', 'commitBuildId',
    ]);
    const now = Date.now();
    const assertAssignmentFallback = (force: boolean): void => {
      if (!force && !assignmentRules.some(entry => versioningAssignmentRuleIsUnconditional(entry))) {
        throw new RpcError(status.FAILED_PRECONDITION, 'At least one unconditional assignment rule must remain');
      }
    };

    if (operation === 'insertAssignmentRule') {
      const update = request.insertAssignmentRule;
      const index = Number(update?.ruleIndex ?? 0);
      if (!Number.isInteger(index) || index < 0) throw new RpcError(status.INVALID_ARGUMENT, 'ruleIndex must be a non-negative integer');
      assignmentRules.splice(Math.min(index, assignmentRules.length), 0,
        this.timestampedVersioningRule(update?.rule, 'insertAssignmentRule.rule', now));
    } else if (operation === 'replaceAssignmentRule') {
      const update = request.replaceAssignmentRule;
      const index = Number(update?.ruleIndex);
      if (!update || !Number.isInteger(index) || index < 0 || index >= assignmentRules.length) {
        throw new RpcError(status.NOT_FOUND, 'Assignment rule index was not found');
      }
      assignmentRules[index] = this.timestampedVersioningRule(update.rule, 'replaceAssignmentRule.rule', now);
      assertAssignmentFallback(Boolean(update.force));
    } else if (operation === 'deleteAssignmentRule') {
      const update = request.deleteAssignmentRule;
      const index = Number(update?.ruleIndex);
      if (!update || !Number.isInteger(index) || index < 0 || index >= assignmentRules.length) {
        throw new RpcError(status.NOT_FOUND, 'Assignment rule index was not found');
      }
      assignmentRules.splice(index, 1);
      assertAssignmentFallback(Boolean(update.force));
    } else if (operation === 'addCompatibleRedirectRule' || operation === 'replaceCompatibleRedirectRule') {
      // versioningOperation returns only an operation the request has.
      const update = request[operation]!;
      const rule: Temporal.api.taskqueue.v1.ICompatibleBuildIdRedirectRule | null | undefined = update.rule;
      if (!rule || typeof rule !== 'object') throw new RpcError(status.INVALID_ARGUMENT, `${operation}.rule is required`);
      const source = this.workerBuildId(rule.sourceBuildId, `${operation}.rule.sourceBuildId`);
      this.workerBuildId(rule.targetBuildId, `${operation}.rule.targetBuildId`);
      const existingIndex = compatibleRedirectRules.findIndex(entry =>
        (entry.rule as Record<string, unknown> | undefined)?.sourceBuildId === source);
      if (operation === 'addCompatibleRedirectRule') {
        if (existingIndex >= 0) throw new RpcError(status.ALREADY_EXISTS, `Redirect rule for Build ID ${source} already exists`);
        compatibleRedirectRules.push({ rule: { ...rule }, createTime: timestamp(now) });
      } else {
        if (existingIndex < 0) throw new RpcError(status.NOT_FOUND, `Redirect rule for Build ID ${source} was not found`);
        compatibleRedirectRules[existingIndex] = { rule: { ...rule }, createTime: timestamp(now) };
      }
      this.assertCompatibleRedirectRules(
        compatibleRedirectRules,
        this.deps.config
          .redirectRuleMaxUpstreamBuildIdsPerQueueForNamespace(namespace.name),
      );
    } else if (operation === 'deleteCompatibleRedirectRule') {
      const update = request.deleteCompatibleRedirectRule;
      const source = this.workerBuildId(update?.sourceBuildId, 'deleteCompatibleRedirectRule.sourceBuildId');
      const index = compatibleRedirectRules.findIndex(entry =>
        (entry.rule as Record<string, unknown> | undefined)?.sourceBuildId === source);
      if (index < 0) throw new RpcError(status.NOT_FOUND, `Redirect rule for Build ID ${source} was not found`);
      compatibleRedirectRules.splice(index, 1);
    } else {
      const update = request.commitBuildId;
      const targetBuildId = this.workerBuildId(update?.targetBuildId, 'commitBuildId.targetBuildId');
      const recentlyPolled = (await this.deps.store.listWorkerBuildIdPollers(namespace.id, taskQueue, targetBuildId))
        .some(poller => poller.lastPollTime >= now - 5 * 60_000);
      if (!recentlyPolled && !update?.force) {
        throw new RpcError(status.FAILED_PRECONDITION, `No recent worker poll was observed for Build ID ${targetBuildId}`);
      }
      for (let index = assignmentRules.length - 1; index >= 0; index--) {
        const rule = assignmentRules[index]!.rule as Record<string, unknown> | undefined;
        const ramp = rule?.percentageRamp as Record<string, unknown> | undefined;
        const fullyRamped = ramp && Number(ramp.rampPercentage) >= 100;
        const isFallbackForTarget = rule?.targetBuildId === targetBuildId && !ramp;
        if ((rule?.targetBuildId === targetBuildId && !isFallbackForTarget) || fullyRamped) assignmentRules.splice(index, 1);
      }
      const committedRule = {
        rule: { targetBuildId, percentageRamp: { rampPercentage: 100 } },
        createTime: timestamp(now),
      };
      const fallbackIndex = assignmentRules.findIndex(entry => versioningAssignmentRuleIsUnconditional(entry));
      assignmentRules.splice(fallbackIndex < 0 ? assignmentRules.length : fallbackIndex, 0, committedRule);
    }

    const assignmentRuleLimit = this.deps.config
      .assignmentRuleLimitPerQueueForNamespace(namespace.name);
    const redirectRuleLimit = this.deps.config
      .redirectRuleLimitPerQueueForNamespace(namespace.name);
    if (assignmentRules.length > assignmentRuleLimit || compatibleRedirectRules.length > redirectRuleLimit) {
      throw new RpcError(status.FAILED_PRECONDITION,
        `Worker versioning rule limits were exceeded (assignment: ${assignmentRuleLimit}, redirect: ${redirectRuleLimit})`);
    }
    const buildIds = new Set<string>();
    for (const entry of assignmentRules) {
      const rule = entry.rule as Record<string, unknown> | undefined;
      if (typeof rule?.targetBuildId === 'string') buildIds.add(rule.targetBuildId);
    }
    for (const entry of compatibleRedirectRules) {
      const rule = entry.rule as Record<string, unknown> | undefined;
      if (typeof rule?.sourceBuildId === 'string') buildIds.add(rule.sourceBuildId);
      if (typeof rule?.targetBuildId === 'string') buildIds.add(rule.targetBuildId);
    }
    await this.assertWorkerBuildIdTaskQueueLimit(namespace.id, namespace.name, taskQueue,
      [...buildIds].filter(buildId => !existingBuildIds.has(buildId)));
    const updated = {
      ...current,
      assignmentRules,
      compatibleRedirectRules,
      conflictVersion: current.conflictVersion + 1,
      updatedAt: now,
    };
    if (!await this.deps.store.updateWorkerVersioningRules(updated, current.conflictVersion)) {
      throw new RpcError(status.FAILED_PRECONDITION, 'Worker versioning rules changed; fetch the current conflict token and retry');
    }
    return {
      assignmentRules: updated.assignmentRules,
      compatibleRedirectRules: updated.compatibleRedirectRules,
      conflictToken: versioningConflictToken(updated.conflictVersion),
    };
  }

  async getWorkerVersioningRules(request: ApiRequest<Temporal.api.workflowservice.v1.IGetWorkerVersioningRulesRequest>): Promise<unknown> {
    const namespace = await this.deps.getNamespaceAsync(request.namespace);
    const record = await this.deps.store.getWorkerVersioningRules(namespace.id, required(request.taskQueue, 'taskQueue'));
    return {
      assignmentRules: record.assignmentRules,
      compatibleRedirectRules: record.compatibleRedirectRules,
      conflictToken: versioningConflictToken(record.conflictVersion),
    };
  }

  private async workerBuildIdCanReceiveNewTasksAsync(namespaceId: string, taskQueue: string, buildId: string): Promise<boolean> {
    const rules = (await this.deps.store.getWorkerVersioningRules(namespaceId, taskQueue)).assignmentRules;
    const possibleTargets: string[] = [];
    let mayReceiveUnversioned = true;
    let usesFallback = true;
    for (const entry of rules) {
      const rule = entry.rule as Record<string, unknown> | undefined;
      const targetBuildId = String(rule?.targetBuildId ?? '');
      if (!targetBuildId) continue;
      const ramp = rule?.percentageRamp as Record<string, unknown> | undefined;
      if (!ramp) {
        possibleTargets.push(targetBuildId);
        mayReceiveUnversioned = false;
        usesFallback = false;
        break;
      }
      const percentage = Math.max(0, Math.min(100, Number(ramp.rampPercentage ?? 0)));
      if (percentage > 0) possibleTargets.push(targetBuildId);
      if (percentage >= 100) {
        mayReceiveUnversioned = false;
        usesFallback = false;
        break;
      }
    }
    if (usesFallback) {
      const defaultBuildId = (await this.deps.store.getWorkerBuildIdCompatibility(namespaceId, taskQueue))[0]?.[0] ?? '';
      if (defaultBuildId) {
        possibleTargets.push(defaultBuildId);
        mayReceiveUnversioned = false;
      }
    }
    if (!buildId) return mayReceiveUnversioned;
    for (const target of possibleTargets) {
      if (await this.deps.legacyBuildIdCanReceiveTaskAsync(namespaceId, taskQueue, target, buildId)) return true;
    }
    return false;
  }

  private async workflowReachabilityTargetsAsync(
    namespaceId: string,
    workflow: WorkflowRecord,
    history: Uint8Array[],
  ): Promise<Array<{ taskQueue: string; assignmentTaskQueue: string; buildId: string }>> {
    const workflowBuildId = await this.deps.workflowAssignedBuildIdAsync(namespaceId, workflow.taskQueue, history) ||
      await this.deps.assignmentRuleBuildIdAsync(namespaceId, workflow.taskQueue, workflow.runId);
    const targets: Array<{ taskQueue: string; assignmentTaskQueue: string; buildId: string }> = [];
    if (workflow.taskQueue) {
      targets.push({ taskQueue: workflow.taskQueue, assignmentTaskQueue: workflow.taskQueue, buildId: workflowBuildId });
    }
    const activityAssignmentBuildIds = new Map<string, Promise<string>>();
    for (const event of history) {
      if (historyEventType(event) !== EventType.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED) continue;
      const attributes = eventAttributes(event, 'activityTaskScheduledEventAttributes');
      const activityQueue = String(attributes?.taskQueue?.name ?? '');
      if (!activityQueue) continue;
      const inheritsWorkflowBuildId = Boolean(attributes?.useWorkflowBuildId);
      const assignmentTaskQueue = inheritsWorkflowBuildId ? workflow.taskQueue : activityQueue;
      let buildId: string;
      if (inheritsWorkflowBuildId) {
        buildId = workflowBuildId;
      } else {
        let assignmentBuildId = activityAssignmentBuildIds.get(activityQueue);
        if (!assignmentBuildId) {
          assignmentBuildId = this.deps.assignmentRuleBuildIdAsync(namespaceId, activityQueue, workflow.runId);
          activityAssignmentBuildIds.set(activityQueue, assignmentBuildId);
        }
        buildId = await assignmentBuildId;
      }
      targets.push({
        taskQueue: activityQueue,
        assignmentTaskQueue,
        buildId,
      });
    }
    return targets;
  }

  async getWorkerTaskReachability(request: ApiRequest<Temporal.api.workflowservice.v1.IGetWorkerTaskReachabilityRequest>, enforceBuildIdLimit = false): Promise<unknown> {
    const requestedBuildIds = ((request.buildIds ?? []) as unknown[]).map(value => String(value ?? ''));
    if (!requestedBuildIds.length) throw new RpcError(status.INVALID_ARGUMENT, 'At least one buildId is required');
    const buildIdLimit = this.deps.config.reachabilityQueryBuildIdLimit();
    if (enforceBuildIdLimit && requestedBuildIds.length > buildIdLimit) {
      throw new RpcError(status.INVALID_ARGUMENT, `Too many build ids queried at once, limit: ${buildIdLimit}`);
    }
    const buildIds = [...new Set(requestedBuildIds)];
    const maxBuildIdSize = this.deps.config.workerBuildIdSizeLimit();
    for (const buildId of buildIds) {
      if (buildId && Buffer.byteLength(buildId, 'utf8') > maxBuildIdSize) {
        throw new RpcError(status.INVALID_ARGUMENT, `Build IDs are limited to ${maxBuildIdSize} bytes`);
      }
    }
    const requestedQueues = [...new Set(((request.taskQueues ?? []) as unknown[]).map(value => String(value ?? '')))];
    if (requestedQueues.some(queue => !queue)) throw new RpcError(status.INVALID_ARGUMENT, 'Task queue names must not be empty');
    if (!requestedQueues.length && buildIds.includes('')) {
      throw new RpcError(status.INVALID_ARGUMENT, 'At least one task queue is required when querying an unversioned worker');
    }
    const namespace = await this.deps.getNamespaceAsync(request.namespace);
    const taskQueueEntries = await mapLimit(buildIds, async buildId => [
      buildId,
      requestedQueues.length ? requestedQueues : await this.deps.store.listWorkerBuildIdTaskQueues(namespace.id, buildId),
    ] as const);
    const taskQueuesByBuildId = new Map(taskQueueEntries);
    const scanLimit = this.deps.config.reachabilityTaskQueueScanLimit();
    const scannedQueuesByBuildId = new Map([...taskQueuesByBuildId].map(([buildId, queues]) => [
      buildId, new Set(queues.slice(0, scanLimit)),
    ]));
    const buildIdsByScannedQueue = new Map<string, string[]>();
    for (const [buildId, queues] of scannedQueuesByBuildId) {
      for (const queue of queues) {
        const queueBuildIds = buildIdsByScannedQueue.get(queue) ?? [];
        queueBuildIds.push(buildId);
        buildIdsByScannedQueue.set(queue, queueBuildIds);
      }
    }
    const requestedReachability = Number(request.reachability ?? 0);
    const taskReachability = temporal.api.enums.v1.TaskReachability;
    const existingMode = requestedReachability === taskReachability.TASK_REACHABILITY_UNSPECIFIED ||
      requestedReachability === taskReachability.TASK_REACHABILITY_EXISTING_WORKFLOWS;
    const openMode = requestedReachability === taskReachability.TASK_REACHABILITY_OPEN_WORKFLOWS;
    const closedMode = requestedReachability === taskReachability.TASK_REACHABILITY_CLOSED_WORKFLOWS;
    if (!existingMode && !openMode && !closedMode &&
      requestedReachability !== taskReachability.TASK_REACHABILITY_NEW_WORKFLOWS) {
      throw new RpcError(status.INVALID_ARGUMENT, `Unknown task reachability ${requestedReachability}`);
    }
    const openReachable = new Set<string>();
    const closedReachable = new Set<string>();
    const considerExecution = async (workflow: WorkflowRecord, history: Uint8Array[], target: Set<string>): Promise<void> => {
      const seenRoutes = new Set<string>();
      for (const route of await this.workflowReachabilityTargetsAsync(namespace.id, workflow, history)) {
        const routeKey = `${route.taskQueue}\u0000${route.assignmentTaskQueue}\u0000${route.buildId}`;
        if (seenRoutes.has(routeKey)) continue;
        seenRoutes.add(routeKey);
        for (const buildId of buildIdsByScannedQueue.get(route.taskQueue) ?? []) {
          const canReceive = buildId
            ? route.buildId !== '' && await this.deps.legacyBuildIdCanReceiveTaskAsync(
              namespace.id, route.assignmentTaskQueue, route.buildId, buildId,
            )
            : route.buildId === '';
          if (canReceive) target.add(`${buildId}\u0000${route.taskQueue}`);
        }
      }
    };
    const filter: WorkflowFilter = { includeInternal: true, openOnly: true };
    if (existingMode || openMode) {
      let cursor: WorkflowListCursor | undefined;
      while (true) {
        const page = await this.deps.store.listWorkflowsPage(namespace.id, filter, 500, cursor);
        if (page.records.length !== page.cursors.length) {
          throw new Error('Open workflow page returned a mismatched record and cursor count');
        }
        await mapLimit(page.records, async workflow => {
          await considerExecution(workflow, await this.deps.store.listHistory(workflowKey(workflow)), openReachable);
        });
        if (page.records.length < 500) break;
        cursor = page.cursors.at(-1);
        if (!cursor) throw new Error('Open workflow page returned no cursor for its last record');
      }
    }
    if (existingMode || closedMode) {
      const closedFilter: WorkflowFilter = { includeInternal: true };
      let cursor: WorkflowListCursor | undefined;
      while (true) {
        const page = await this.deps.store.listArchivedWorkflowsPage(namespace.id, closedFilter, 200, cursor);
        if (page.records.length !== page.cursors.length) {
          throw new Error('Archived workflow page returned a mismatched record and cursor count');
        }
        await mapLimit(page.records, archived =>
          considerExecution(archived.workflow, archived.history, closedReachable));
        cursor = page.nextCursor ?? page.cursors.at(-1);
        if (!cursor) break;
      }
    }
    const reachabilityEntries = buildIds.flatMap(buildId => (taskQueuesByBuildId.get(buildId) ?? [])
      .map(taskQueue => ({ buildId, taskQueue })));
    const queueReachabilities = await mapLimit(reachabilityEntries, async ({ buildId, taskQueue }) => {
      if (!scannedQueuesByBuildId.get(buildId)?.has(taskQueue)) {
        return {
          buildId,
          taskQueueReachability: { taskQueue, reachability: [taskReachability.TASK_REACHABILITY_UNSPECIFIED] },
        };
      }
      const reachability: number[] = [];
      if (await this.workerBuildIdCanReceiveNewTasksAsync(namespace.id, taskQueue, buildId)) {
        reachability.push(taskReachability.TASK_REACHABILITY_NEW_WORKFLOWS);
      }
      const key = `${buildId}\u0000${taskQueue}`;
      if (existingMode && (openReachable.has(key) || closedReachable.has(key))) {
        reachability.push(taskReachability.TASK_REACHABILITY_EXISTING_WORKFLOWS);
      } else if (openMode && openReachable.has(key)) {
        reachability.push(taskReachability.TASK_REACHABILITY_OPEN_WORKFLOWS);
      } else if (closedMode && closedReachable.has(key)) {
        reachability.push(taskReachability.TASK_REACHABILITY_CLOSED_WORKFLOWS);
      }
      return { buildId, taskQueueReachability: { taskQueue, reachability } };
    });
    const reachabilityByBuildId = new Map<string, Array<{ taskQueue: string; reachability: number[] }>>();
    for (const result of queueReachabilities) {
      const values = reachabilityByBuildId.get(result.buildId) ?? [];
      values.push(result.taskQueueReachability);
      reachabilityByBuildId.set(result.buildId, values);
    }
    const buildIdReachability = buildIds.map(buildId => ({
      buildId,
      taskQueueReachability: reachabilityByBuildId.get(buildId) ?? [],
    }));
    return { buildIdReachability };
  }
}
