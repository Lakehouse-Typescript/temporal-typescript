import { randomBytes } from 'node:crypto';
import type { ScheduleRecord } from '../domain.js';
import { normalizeScheduleSpec } from '../history/schedule-engine.js';
import type { ScheduleMessage } from '../history/schedules/schedule-types.js';
import type { NativeAsyncEventStore } from '../persistence/store.js';
import { temporal } from '../temporal-proto.js';
import {
  ChasmConcurrentUpdateError,
  ChasmEngine,
  ChasmExecutionAlreadyStartedError,
  ChasmExecutionClosedError,
  ChasmExecutionNotFoundError,
} from './engine.js';
import type {
  ChasmLibraryDefinition,
  ChasmScheduledTask,
  ChasmTaskContext,
  ChasmTaskDefinition,
} from './registry.js';
import { ChasmRegistry } from './registry.js';

export const TEMPORAL_SCHEDULE_CHASM_LIBRARY = 'temporal';
export const TEMPORAL_SCHEDULE_CHASM_COMPONENT = 'schedule';
export const TEMPORAL_SCHEDULE_CHASM_TASK = 'fire';
export const TEMPORAL_SCHEDULE_CHASM_ARCHETYPE = `${TEMPORAL_SCHEDULE_CHASM_LIBRARY}.${TEMPORAL_SCHEDULE_CHASM_COMPONENT}`;

const scheduleComponentReadConcurrency = 16;

export interface ChasmScheduleState {
  record: ScheduleRecord;
  authority?: 'chasm';
  deleted?: boolean;
  scheduledTransitionCount?: number;
}

export type ChasmScheduleTaskContext = ChasmTaskContext<ChasmScheduleState>;

type ScheduleTaskHandler = (context: ChasmScheduleTaskContext) => Promise<void>;

function invalidScheduleRecord(record: Partial<ScheduleRecord>, reason: string): never {
  throw new Error(`Schedule ${record.namespaceId ?? '(unknown namespace)'}/${record.scheduleId ?? '(unknown ID)'} ${reason}`);
}

function isObject(value: unknown): value is Record<string, unknown> {
  return Boolean(value) && typeof value === 'object' && !Array.isArray(value);
}

function isSafeInteger(value: unknown): value is number {
  return typeof value === 'number' && Number.isSafeInteger(value);
}

function validateManualScheduleActions(record: ScheduleRecord): void {
  let parsed: unknown;
  try {
    parsed = JSON.parse(record.manualActionsData);
  } catch {
    invalidScheduleRecord(record, 'has malformed manual action data');
  }
  if (!isObject(parsed)) invalidScheduleRecord(record, 'has malformed manual action data');
  const state = parsed as Record<string, unknown>;
  if (state.pending !== undefined && !Array.isArray(state.pending)) {
    invalidScheduleRecord(record, 'has malformed pending manual actions');
  }
  for (const [index, pending] of (state.pending as unknown[] | undefined ?? []).entries()) {
    if (!isObject(pending) || typeof pending.requestId !== 'string' || !isSafeInteger(pending.overlapPolicy)) {
      invalidScheduleRecord(record, `has malformed manual action ${index}`);
    }
    if (pending.kind === 'start') {
      if (typeof pending.requestSuffix !== 'string' ||
          !isSafeInteger(pending.scheduledTime) || !isSafeInteger(pending.actualScheduledTime) ||
          !['trigger', 'backfill', 'scheduled'].includes(String(pending.source)) ||
          (pending.deferred !== undefined && typeof pending.deferred !== 'boolean')) {
        invalidScheduleRecord(record, `has malformed manual start action ${index}`);
      }
    } else if (pending.kind === 'backfill') {
      if (!isSafeInteger(pending.backfillIndex) || pending.backfillIndex < 0 ||
          !isSafeInteger(pending.startTime) || !isSafeInteger(pending.endTime) ||
          !isSafeInteger(pending.cursor)) {
        invalidScheduleRecord(record, `has malformed manual backfill action ${index}`);
      }
    } else {
      invalidScheduleRecord(record, `has unknown manual action kind at index ${index}`);
    }
  }
  if (state.completedRequestIds !== undefined &&
      (!Array.isArray(state.completedRequestIds) || state.completedRequestIds.some(value => typeof value !== 'string'))) {
    invalidScheduleRecord(record, 'has malformed completed manual action IDs');
  }
  for (const field of ['createRequestId', 'lastCompletionResult', 'continuedFailure'] as const) {
    if (state[field] !== undefined && typeof state[field] !== 'string') {
      invalidScheduleRecord(record, `has malformed ${field}`);
    }
  }
}

function validateScheduleRecord(record: ScheduleRecord): void {
  if (!record || typeof record.namespaceId !== 'string' || !record.namespaceId ||
      typeof record.scheduleId !== 'string' || !record.scheduleId) {
    invalidScheduleRecord(record ?? {}, 'has invalid identity');
  }
  for (const [field, value] of [
    ['schedule data', record.scheduleData],
    ['info data', record.infoData],
    ['memo data', record.memoData],
    ['search attributes data', record.searchAttributesData],
    ['conflict token', record.conflictToken],
  ] as const) {
    if (!(value instanceof Uint8Array)) invalidScheduleRecord(record, `has invalid ${field}`);
  }
  if (record.conflictToken.byteLength === 0) invalidScheduleRecord(record, 'has an empty conflict token');
  if (record.paused !== undefined && typeof record.paused !== 'boolean') {
    invalidScheduleRecord(record, 'has an invalid paused flag');
  }
  if (!isSafeInteger(record.actionCount) || record.actionCount < 0) {
    invalidScheduleRecord(record, 'has an invalid action count');
  }
  for (const [field, value] of [
    ['createdAt', record.createdAt],
    ['updatedAt', record.updatedAt],
  ] as const) {
    if (!isSafeInteger(value) || value < 0) invalidScheduleRecord(record, `has an invalid ${field}`);
  }
  for (const [field, value] of [
    ['nextScheduledTime', record.nextScheduledTime],
    ['nextScheduledActionTime', record.nextScheduledActionTime],
    ['nextActionTime', record.nextActionTime],
    ['bufferedTime', record.bufferedTime],
    ['bufferedScheduledTime', record.bufferedScheduledTime],
  ] as const) {
    if (value !== null && !isSafeInteger(value)) invalidScheduleRecord(record, `has an invalid ${field}`);
  }

  let schedule: ScheduleMessage;
  try {
    schedule = temporal.api.schedule.v1.Schedule.decode(record.scheduleData);
    temporal.api.schedule.v1.ScheduleInfo.decode(record.infoData);
    temporal.api.common.v1.Memo.decode(record.memoData);
    temporal.api.common.v1.SearchAttributes.decode(record.searchAttributesData);
  } catch {
    invalidScheduleRecord(record, 'contains malformed protobuf state');
  }
  const startWorkflow = schedule.action?.startWorkflow;
  if (!schedule.spec || !startWorkflow) {
    invalidScheduleRecord(record, 'is missing its schedule spec or start workflow action');
  }
  if (!startWorkflow.workflowType?.name || !startWorkflow.taskQueue?.name) {
    invalidScheduleRecord(record, 'is missing its workflow type or task queue');
  }
  if (record.paused !== undefined && record.paused !== (schedule.state?.paused === true)) {
    invalidScheduleRecord(record, 'has a paused flag that does not match its Schedule data');
  }
  try {
    normalizeScheduleSpec(schedule.spec);
  } catch (error) {
    invalidScheduleRecord(record,
      `has an invalid schedule spec: ${error instanceof Error ? error.message : String(error)}`);
  }
  validateManualScheduleActions(record);
}

function encodeRecord(record: ScheduleRecord): Record<string, unknown> {
  return {
    ...record,
    scheduleData: Buffer.from(record.scheduleData).toString('base64'),
    infoData: Buffer.from(record.infoData).toString('base64'),
    memoData: Buffer.from(record.memoData).toString('base64'),
    searchAttributesData: Buffer.from(record.searchAttributesData).toString('base64'),
    conflictToken: Buffer.from(record.conflictToken).toString('base64'),
  };
}

function decodeRecord(value: unknown): ScheduleRecord {
  if (!value || typeof value !== 'object' || Array.isArray(value)) {
    throw new Error('CHASM schedule state is malformed');
  }
  const input = value as Record<string, unknown>;
  const decode = (field: string): Uint8Array => {
    const encoded = input[field];
    if (typeof encoded !== 'string') throw new Error(`CHASM schedule state ${field} is malformed`);
    const decoded = Buffer.from(encoded, 'base64');
    if (decoded.toString('base64') !== encoded) throw new Error(`CHASM schedule state ${field} is malformed`);
    return decoded;
  };
  if (typeof input.namespaceId !== 'string' || typeof input.scheduleId !== 'string' ||
      typeof input.manualActionsData !== 'string') {
    throw new Error('CHASM schedule state identity or action data is malformed');
  }
  const integer = (field: string): number => {
    const value = input[field];
    if (!isSafeInteger(value)) throw new Error(`CHASM schedule state ${field} is malformed`);
    return value;
  };
  const nullableInteger = (field: string): number | null => {
    const value = input[field];
    if (value === null) return null;
    if (!isSafeInteger(value)) throw new Error(`CHASM schedule state ${field} is malformed`);
    return value;
  };
  if (input.paused !== undefined && typeof input.paused !== 'boolean') {
    throw new Error('CHASM schedule state paused is malformed');
  }
  const record: ScheduleRecord = {
    namespaceId: input.namespaceId,
    scheduleId: input.scheduleId,
    scheduleData: decode('scheduleData'),
    ...(typeof input.paused === 'boolean' ? { paused: input.paused } : {}),
    infoData: decode('infoData'),
    memoData: decode('memoData'),
    searchAttributesData: decode('searchAttributesData'),
    conflictToken: decode('conflictToken'),
    nextScheduledTime: nullableInteger('nextScheduledTime'),
    nextScheduledActionTime: nullableInteger('nextScheduledActionTime'),
    nextActionTime: nullableInteger('nextActionTime'),
    bufferedTime: nullableInteger('bufferedTime'),
    bufferedScheduledTime: nullableInteger('bufferedScheduledTime'),
    manualActionsData: input.manualActionsData,
    actionCount: integer('actionCount'),
    createdAt: integer('createdAt'),
    updatedAt: integer('updatedAt'),
  };
  validateScheduleRecord(record);
  return record;
}

function scheduleTaskData(record: ScheduleRecord): Uint8Array {
  return new TextEncoder().encode(JSON.stringify({
    conflictToken: Buffer.from(record.conflictToken).toString('base64'),
  }));
}

function scheduleTasks(record: ScheduleRecord): ChasmScheduledTask[] {
  if (record.nextActionTime === null) return [];
  return [{
    type: TEMPORAL_SCHEDULE_CHASM_TASK,
    scheduledTime: record.nextActionTime,
    data: scheduleTaskData(record),
    dataEncoding: 'json/plain',
  }];
}

function taskMatchesState(context: ChasmScheduleTaskContext): boolean {
  if (context.state.authority !== 'chasm' || context.state.deleted || context.state.record.nextActionTime === null ||
      context.task.scheduledTime !== context.state.record.nextActionTime || !context.task.data ||
      context.state.scheduledTransitionCount !== undefined &&
        context.task.transitionCount !== context.state.scheduledTransitionCount) return false;
  try {
    const payload = JSON.parse(new TextDecoder().decode(context.task.data)) as { conflictToken?: unknown };
    return typeof payload.conflictToken === 'string' &&
      payload.conflictToken === Buffer.from(context.state.record.conflictToken).toString('base64');
  } catch {
    return false;
  }
}

function quoteVisibilityKeyword(value: string): string {
  return `'${value.replace(/\\/g, '\\\\').replace(/'/g, "''")}'`;
}

export function createTemporalScheduleChasmLibrary(): {
  definition: ChasmLibraryDefinition;
  setTaskHandler(handler: ScheduleTaskHandler): void;
} {
  let taskHandler: ScheduleTaskHandler | undefined;
  const task: ChasmTaskDefinition = {
    name: TEMPORAL_SCHEDULE_CHASM_TASK,
    kind: 'side-effect',
    validate: context => taskMatchesState(context as ChasmScheduleTaskContext),
    executeSideEffect: async context => {
      if (!taskHandler) throw new Error('CHASM schedule task handler is not configured');
      await taskHandler(context as ChasmScheduleTaskContext);
    },
  };
  return {
    definition: {
      name: TEMPORAL_SCHEDULE_CHASM_LIBRARY,
      components: [{
        name: TEMPORAL_SCHEDULE_CHASM_COMPONENT,
        initialize(input: ScheduleRecord, context) {
          validateScheduleRecord(input);
          if (input.namespaceId !== context.namespaceId || input.scheduleId !== context.businessId) {
            throw new Error('CHASM schedule identity does not match its execution key');
          }
          return {
            state: { record: input, authority: 'chasm', scheduledTransitionCount: context.transitionCount },
            tasks: scheduleTasks(input),
          };
        },
        transition(state: ChasmScheduleState, event: { record: ScheduleRecord }, context) {
          validateScheduleRecord(event?.record);
          if (!event?.record || event.record.namespaceId !== context.namespaceId ||
              event.record.scheduleId !== context.businessId) {
            throw new Error('CHASM schedule transition identity does not match its execution key');
          }
          return {
            state: { record: event.record, authority: 'chasm', scheduledTransitionCount: context.transitionCount },
            tasks: scheduleTasks(event.record),
          };
        },
        refreshTasks(state: ChasmScheduleState, context) {
          return {
            state: { ...state, scheduledTransitionCount: context.transitionCount },
            tasks: state.authority === 'chasm' && !state.deleted ? scheduleTasks(state.record) : [],
          };
        },
        terminate(state: ChasmScheduleState) {
          return { state: { ...state, deleted: true }, lifecycleState: 'completed' };
        },
        serializeState(state: ChasmScheduleState) {
          return {
            data: new TextEncoder().encode(JSON.stringify({
              record: encodeRecord(state.record),
              ...(state.authority === 'chasm' ? { authority: 'chasm' } : {}),
              ...(state.deleted ? { deleted: true } : {}),
              ...(state.scheduledTransitionCount === undefined
                ? {} : { scheduledTransitionCount: state.scheduledTransitionCount }),
            })),
            encoding: 'temporal.schedule/v1',
          };
        },
        deserializeState(data, encoding, key) {
          if (encoding !== 'temporal.schedule/v1') throw new Error(`Unsupported CHASM schedule state encoding ${encoding}`);
          if (!key) throw new Error('CHASM schedule deserialization requires its execution key');
          let parsedValue: unknown;
          try {
            parsedValue = JSON.parse(new TextDecoder('utf-8', { fatal: true }).decode(data));
          } catch {
            throw new Error('CHASM schedule state is malformed JSON');
          }
          if (!isObject(parsedValue)) throw new Error('CHASM schedule state is malformed');
          const authority = parsedValue.authority;
          if (authority !== undefined && authority !== 'chasm') {
            throw new Error('CHASM schedule state has an invalid authority marker');
          }
          const deleted = parsedValue.deleted;
          if (deleted !== undefined && typeof deleted !== 'boolean') {
            throw new Error('CHASM schedule state has an invalid deleted marker');
          }
          const scheduledTransitionCount = parsedValue.scheduledTransitionCount;
          if (scheduledTransitionCount !== undefined &&
            (!isSafeInteger(scheduledTransitionCount) || scheduledTransitionCount < 0)) {
            throw new Error('CHASM schedule state has an invalid task generation');
          }
          const record = decodeRecord(parsedValue.record);
          if (record.namespaceId !== key.namespaceId || record.scheduleId !== key.businessId) {
            throw new Error('CHASM schedule state identity does not match its execution key');
          }
          return {
            record,
            ...(authority === 'chasm' ? { authority: 'chasm' as const } : {}),
            ...(deleted === true ? { deleted: true } : {}),
            ...(scheduledTransitionCount === undefined ? {} : { scheduledTransitionCount }),
          };
        },
        visibility: {
          searchAttributeTypes: {
            SchedulePaused: temporal.api.enums.v1.IndexedValueType.INDEXED_VALUE_TYPE_BOOL,
          },
          getSearchAttributes(state: ChasmScheduleState) {
            const schedule = temporal.api.schedule.v1.Schedule.decode(state.record.scheduleData);
            return { SchedulePaused: schedule.state?.paused === true };
          },
        },
      }],
      tasks: [task],
    },
    setTaskHandler(handler) {
      taskHandler = handler;
    },
  };
}

export class ScheduleChasmCoordinator {
  private readonly archetypeId: number;

  constructor(
    private readonly store: NativeAsyncEventStore,
    private readonly engine: ChasmEngine,
    registry: ChasmRegistry,
  ) {
    const component = registry.componentByName(TEMPORAL_SCHEDULE_CHASM_ARCHETYPE);
    if (!component) throw new Error(`CHASM component ${TEMPORAL_SCHEDULE_CHASM_ARCHETYPE} is not registered`);
    this.archetypeId = component.archetypeId;
  }

  async sync(record: ScheduleRecord): Promise<void> {
    for (let attempt = 0; attempt < 16; attempt++) {
      const current = await this.store.getCurrentChasmExecution(
        record.namespaceId, record.scheduleId, this.archetypeId,
      );
      if (current && (current.state === 'completed' || current.state === 'failed')) {
        const state = await this.engine.readComponent<ChasmScheduleState>({
          namespaceId: current.namespaceId,
          businessId: current.businessId,
          runId: current.runId,
          archetypeId: current.archetypeId,
        });
        if (state.deleted || state.authority === 'chasm') {
          await this.project(record.namespaceId, record.scheduleId);
          return;
        }
      }
      if (!current || current.state === 'completed' || current.state === 'failed') {
        try {
          await this.engine.startExecution({
            namespaceId: record.namespaceId,
            businessId: record.scheduleId,
            archetype: this.archetypeId,
            input: record,
          });
        } catch (error) {
          if (!(error instanceof ChasmExecutionAlreadyStartedError) || attempt === 15) throw error;
        }
        continue;
      }

      const key = {
        namespaceId: current.namespaceId,
        businessId: current.businessId,
        runId: current.runId,
        archetypeId: current.archetypeId,
      };
      const state = await this.engine.readComponent<ChasmScheduleState>(key);
      if (state.deleted || state.authority === 'chasm') {
        await this.project(record.namespaceId, record.scheduleId);
        return;
      }
      try {
        await this.engine.updateComponent({
          key,
          event: { record },
          expectedTransitionCount: current.transitionCount,
        });
        await this.project(record.namespaceId, record.scheduleId);
        return;
      } catch (error) {
        if (!(error instanceof ChasmConcurrentUpdateError || error instanceof ChasmExecutionClosedError ||
            error instanceof ChasmExecutionNotFoundError) || attempt === 15) throw error;
      }
    }
    throw new Error(`CHASM schedule ${record.namespaceId}/${record.scheduleId} could not be synchronized`);
  }

  private async deleteProjectionForRun(namespaceId: string, scheduleId: string, runId: string): Promise<void> {
    for (let attempt = 0; attempt < 16; attempt++) {
      const current = await this.store.getCurrentChasmExecution(namespaceId, scheduleId, this.archetypeId);
      if (current && current.runId !== runId) return;
      const projection = await this.store.getSchedule(namespaceId, scheduleId);
      if (!projection) return;
      const latest = await this.store.getCurrentChasmExecution(namespaceId, scheduleId, this.archetypeId);
      if (latest && latest.runId !== runId) return;
      if (await this.store.deleteSchedule(namespaceId, scheduleId, projection.conflictToken)) return;
    }
    throw new Error(`CHASM schedule ${namespaceId}/${scheduleId} projection could not be deleted`);
  }

  async project(namespaceId: string, scheduleId: string): Promise<void> {
    for (let attempt = 0; attempt < 16; attempt++) {
      const current = await this.store.getCurrentChasmExecution(namespaceId, scheduleId, this.archetypeId);
      if (!current) return;
      const key = {
        namespaceId: current.namespaceId,
        businessId: current.businessId,
        runId: current.runId,
        archetypeId: current.archetypeId,
      };
      const state = await this.engine.readComponent<ChasmScheduleState>(key);
      const existing = await this.store.getSchedule(namespaceId, scheduleId);
      if (state.deleted) {
        await this.deleteProjectionForRun(namespaceId, scheduleId, current.runId);
        const latest = await this.store.getCurrentChasmExecution(namespaceId, scheduleId, this.archetypeId);
        if (latest && (latest.runId !== current.runId || latest.transitionCount !== current.transitionCount)) continue;
        return;
      }

      const record = state.record;
      if (existing && Buffer.from(existing.conflictToken).equals(Buffer.from(record.conflictToken))) {
        const latest = await this.store.getCurrentChasmExecution(namespaceId, scheduleId, this.archetypeId);
        if (latest?.runId === current.runId && latest.transitionCount === current.transitionCount &&
          latest.state === current.state) return;
        continue;
      }

      const beforeWrite = await this.store.getCurrentChasmExecution(namespaceId, scheduleId, this.archetypeId);
      if (beforeWrite?.runId !== current.runId || beforeWrite.transitionCount !== current.transitionCount ||
        beforeWrite.state !== current.state) continue;
      const projected = existing
        ? await this.store.updateSchedule(record, existing.conflictToken)
        : await this.store.createSchedule(record);
      if (!projected) continue;

      const latest = await this.store.getCurrentChasmExecution(namespaceId, scheduleId, this.archetypeId);
      if (!latest) return;
      if (latest.runId === current.runId && latest.transitionCount === current.transitionCount &&
        latest.state === current.state) return;
    }
    throw new Error(`CHASM schedule ${namespaceId}/${scheduleId} projection could not be synchronized`);
  }

  async create(record: ScheduleRecord): Promise<boolean> {
    try {
      const result = await this.engine.startExecution({
        namespaceId: record.namespaceId,
        businessId: record.scheduleId,
        archetype: this.archetypeId,
        input: record,
      });
      await this.project(record.namespaceId, record.scheduleId);
      return result.created;
    } catch (error) {
      if (error instanceof ChasmExecutionAlreadyStartedError) {
        await this.project(record.namespaceId, record.scheduleId);
        return false;
      }
      throw error;
    }
  }

  async get(namespaceId: string, scheduleId: string): Promise<ScheduleRecord | undefined> {
    const current = await this.store.getCurrentChasmExecution(namespaceId, scheduleId, this.archetypeId);
    if (!current || current.state === 'completed' || current.state === 'failed') return undefined;
    const key = {
      namespaceId: current.namespaceId,
      businessId: current.businessId,
      runId: current.runId,
      archetypeId: current.archetypeId,
    };
    const state = await this.engine.readComponent<ChasmScheduleState>(key);
    return state.deleted ? undefined : state.record;
  }

  async update(record: ScheduleRecord, expectedConflictToken: Uint8Array): Promise<boolean> {
    for (let attempt = 0; attempt < 16; attempt++) {
      const current = await this.store.getCurrentChasmExecution(
        record.namespaceId, record.scheduleId, this.archetypeId,
      );
      if (!current || current.state === 'completed' || current.state === 'failed') return false;
      const key = {
        namespaceId: current.namespaceId,
        businessId: current.businessId,
        runId: current.runId,
        archetypeId: current.archetypeId,
      };
      const state = await this.engine.readComponent<ChasmScheduleState>(key);
      if (state.deleted || !Buffer.from(state.record.conflictToken).equals(Buffer.from(expectedConflictToken))) return false;
      try {
        await this.engine.updateComponent({ key, event: { record }, expectedTransitionCount: current.transitionCount });
        await this.project(record.namespaceId, record.scheduleId);
        return true;
      } catch (error) {
        if (!(error instanceof ChasmConcurrentUpdateError || error instanceof ChasmExecutionClosedError ||
            error instanceof ChasmExecutionNotFoundError) || attempt === 15) throw error;
      }
    }
    return false;
  }

  async list(input: {
    namespaceId: string;
    pageSize: number;
    paused?: boolean;
    scheduleId?: string;
    afterScheduleId?: string;
    offset?: number;
  }): Promise<ScheduleRecord[]> {
    const query: string[] = [];
    if (input.afterScheduleId !== undefined) {
      query.push(`BusinessId > ${quoteVisibilityKeyword(input.afterScheduleId)}`);
    }
    if (input.paused !== undefined) query.push(`SchedulePaused = ${input.paused}`);
    const executions = await this.engine.listExecutions({
      namespaceId: input.namespaceId,
      archetype: this.archetypeId,
      state: 'running',
      ...(input.scheduleId === undefined ? {} : { businessId: input.scheduleId }),
      ...(query.length === 0 ? {} : { query: query.join(' AND ') }),
      orderBy: 'BusinessId ASC',
      pageSize: input.pageSize,
      offset: input.offset ?? 0,
    });
    const schedules: ScheduleRecord[] = [];
    for (let offset = 0; offset < executions.length; offset += scheduleComponentReadConcurrency) {
      const batch = executions.slice(offset, offset + scheduleComponentReadConcurrency);
      schedules.push(...await Promise.all(batch.map(async execution => {
        const state = await this.engine.readComponent<ChasmScheduleState>({
          namespaceId: execution.namespaceId,
          businessId: execution.businessId,
          runId: execution.runId,
          archetypeId: execution.archetypeId,
        });
        return state.record;
      })));
    }
    return schedules;
  }

  async count(input: { namespaceId: string; paused?: boolean; scheduleId?: string }): Promise<number> {
    const query = input.paused === undefined ? undefined : `SchedulePaused = ${input.paused}`;
    return this.engine.countExecutions({
      namespaceId: input.namespaceId,
      archetype: this.archetypeId,
      state: 'running',
      ...(input.scheduleId === undefined ? {} : { businessId: input.scheduleId }),
      ...(query === undefined ? {} : { query }),
    });
  }

  async remove(namespaceId: string, scheduleId: string): Promise<void> {
    const current = await this.store.getCurrentChasmExecution(namespaceId, scheduleId, this.archetypeId);
    if (!current || current.state === 'completed' || current.state === 'failed') return;
    await this.engine.deleteExecution({
      key: {
        namespaceId: current.namespaceId,
        businessId: current.businessId,
        runId: current.runId,
        archetypeId: current.archetypeId,
      },
      request: { identity: 'temporal-schedule', reason: 'Schedule deleted' },
    });
    await this.deleteProjectionForRun(namespaceId, scheduleId, current.runId);
    await this.project(namespaceId, scheduleId);
  }

  async handleTask(
    context: ChasmScheduleTaskContext,
    localClusterName: string,
    processDueSchedule: (record: ScheduleRecord, now: number) => Promise<unknown>,
  ): Promise<void> {
    const stateRecord = context.state.record;
    const namespace = await this.store.getNamespaceById(stateRecord.namespaceId);
    if (namespace?.replicationConfig.activeClusterName !== localClusterName) {
      throw new Error(`Schedule ${stateRecord.namespaceId}/${stateRecord.scheduleId} is active on another cluster`);
    }
    if (context.state.authority !== 'chasm' || context.state.deleted ||
        stateRecord.nextActionTime !== context.task.scheduledTime) return;

    await processDueSchedule(stateRecord, context.now);
    let updated = await this.get(stateRecord.namespaceId, stateRecord.scheduleId);
    if (!updated) return;
    if (Buffer.from(updated.conflictToken).equals(Buffer.from(stateRecord.conflictToken)) &&
        updated.nextActionTime !== null && updated.nextActionTime <= context.now) {
      const delayed: ScheduleRecord = {
        ...updated,
        conflictToken: randomBytes(16),
        nextActionTime: context.now + 1000,
        updatedAt: context.now,
      };
      if (await this.update(delayed, updated.conflictToken)) updated = delayed;
      else updated = await this.get(stateRecord.namespaceId, stateRecord.scheduleId);
      if (!updated) return;
    }
  }
}
