import type { WorkflowListCursor, WorkflowRecord, WorkflowSortValue } from '../domain.js';
import { activityArchetypeId, nexusOperationArchetypeId, syntheticWorkflowTypes, workflowArchetypeId } from '../chasm/archetypes.js';

export interface WorkflowVisibilitySearchAttribute {
  name: string;
  type: number;
  textValues: string[];
  textTokens: string[];
  numberValues: number[];
  boolValues: boolean[];
  sortText?: string;
  sortNumber?: number;
  sortBool?: boolean;
}

export interface WorkflowVisibilityDocument extends WorkflowRecord {
  executionStatus: string;
  executionDurationNs?: number;
  historyLength?: number;
  stateTransitionCountForVisibility?: number;
  stateTransitionCount?: number;
  temporalNamespaceDivision: string;
  visibilitySearchAttributes: WorkflowVisibilitySearchAttribute[];
}

export interface WorkflowSortExpression {
  expression: string;
  direction: 'ASC' | 'DESC';
  nulls: 'FIRST' | 'LAST';
}

export function workflowSortValue(value: unknown): WorkflowSortValue {
  if (value === null || value === undefined) return null;
  if (typeof value === 'string' || typeof value === 'number' || typeof value === 'boolean') return value;
  if (typeof value === 'bigint') return value.toString();
  throw new TypeError('Workflow visibility sort value is not serializable');
}

export function workflowCursorAfterSql(
  expressions: readonly WorkflowSortExpression[],
  cursor: WorkflowListCursor,
  placeholder: (value: WorkflowSortValue) => string,
  nullEquality: 'IS' | 'IS NOT DISTINCT FROM',
): string {
  if (cursor.sortValues.length !== expressions.length) {
    throw new TypeError('Workflow visibility cursor does not match the current sort order');
  }
  const terms: string[] = [];
  for (let index = 0; index < expressions.length; index++) {
    const prefix = expressions.slice(0, index).map((entry, prefixIndex) =>
      `${entry.expression} ${nullEquality} ${placeholder(cursor.sortValues[prefixIndex]!)}`);
    const entry = expressions[index]!;
    const value = cursor.sortValues[index]!;
    let after: string;
    if (value === null) {
      after = entry.nulls === 'FIRST' ? `${entry.expression} IS NOT NULL` : 'FALSE';
    } else {
      const operator = entry.direction === 'ASC' ? '>' : '<';
      const compare = `${entry.expression} ${operator} ${placeholder(value)}`;
      after = entry.nulls === 'LAST' ? `(${entry.expression} IS NULL OR ${compare})` : compare;
    }
    terms.push([...prefix, after].join(' AND '));
  }
  return terms.length ? `(${terms.join(' OR ')})` : 'FALSE';
}

export interface WorkflowSearchAttributeValueRow {
  attribute_name: string;
  attribute_type: number;
  value_index: number;
  value_text: string | null;
  text_token: string | null;
  number_value: number | string | null;
  bool_value: boolean | number | null;
}

export function workflowVisibilityDocument(
  workflow: WorkflowRecord,
  rows: WorkflowSearchAttributeValueRow[],
): WorkflowVisibilityDocument {
  const attributes = new Map<string, WorkflowVisibilitySearchAttribute>();
  for (const row of rows) {
    let attribute = attributes.get(row.attribute_name);
    if (!attribute) {
      attribute = {
        name: row.attribute_name,
        type: row.attribute_type,
        textValues: [],
        textTokens: [],
        numberValues: [],
        boolValues: [],
      };
      attributes.set(row.attribute_name, attribute);
    }
    if (row.value_text !== null && !attribute.textValues.includes(row.value_text)) {
      attribute.textValues.push(row.value_text);
      attribute.sortText ??= row.value_text;
    }
    if (row.text_token !== null) attribute.textTokens.push(row.text_token);
    if (row.number_value !== null) {
      const value = Number(row.number_value);
      if (Number.isFinite(value)) {
        attribute.numberValues.push(value);
        attribute.sortNumber ??= value;
      }
    }
    if (row.bool_value !== null) {
      const value = row.bool_value === true || Number(row.bool_value) === 1;
      attribute.boolValues.push(value);
      attribute.sortBool ??= value;
    }
  }

  const closed = workflow.status !== 'running' && workflow.status !== 'paused';
  const archetypeId = workflow.workflowType === syntheticWorkflowTypes.standaloneActivity
    ? activityArchetypeId
    : workflow.workflowType === syntheticWorkflowTypes.internalNexusHttp ||
        workflow.workflowType === syntheticWorkflowTypes.standaloneNexusOperation
      ? nexusOperationArchetypeId
      : workflowArchetypeId;
  return {
    ...workflow,
    executionStatus: executionStatusName(workflow.status),
    ...(closed ? { executionDurationNs:
      ((workflow.closeTime ?? workflow.startTime) - (workflow.executionTime ?? workflow.startTime)) * 1_000_000 } : {}),
    ...(closed ? { historyLength: workflow.nextEventId - 1 } : {}),
    ...(closed ? { stateTransitionCountForVisibility: workflow.stateTransitionCount } : {}),
    ...(closed && workflow.stateTransitionCount !== undefined
      ? { stateTransitionCount: workflow.stateTransitionCount } : {}),
    temporalNamespaceDivision: String(archetypeId),
    visibilitySearchAttributes: [...attributes.values()],
  };
}

function executionStatusName(status: WorkflowRecord['status']): string {
  switch (status) {
    case 'running': return 'Running';
    case 'completed': return 'Completed';
    case 'failed': return 'Failed';
    case 'canceled': return 'Canceled';
    case 'terminated': return 'Terminated';
    case 'continued-as-new': return 'ContinuedAsNew';
    case 'timed-out': return 'TimedOut';
    case 'paused': return 'Paused';
  }
}
