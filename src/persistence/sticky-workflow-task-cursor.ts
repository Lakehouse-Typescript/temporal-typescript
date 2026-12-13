import type { WorkflowKey } from '../domain.js';

export type StaleStickyWorkflowTaskCursor = Pick<WorkflowKey, 'workflowId' | 'runId'>;

export function encodeStaleStickyWorkflowTaskCursor(
  namespaceId: string,
  taskQueue: string,
  workflow: StaleStickyWorkflowTaskCursor,
): string {
  const encoded = Buffer.from(JSON.stringify([namespaceId, taskQueue, workflow.workflowId, workflow.runId]), 'utf8')
    .toString('base64url');
  return `s.${encoded}`;
}

export function decodeStaleStickyWorkflowTaskCursor(
  pageToken: string | undefined,
  namespaceId: string,
  taskQueue: string,
): StaleStickyWorkflowTaskCursor | undefined {
  if (pageToken === undefined) return undefined;
  if (!pageToken.startsWith('s.')) throw new TypeError('Stale sticky workflow task page token is invalid');
  const encoded = pageToken.slice(2);
  let value: unknown;
  try {
    const bytes = Buffer.from(encoded, 'base64url');
    if (!encoded || bytes.toString('base64url') !== encoded) throw new TypeError();
    value = JSON.parse(bytes.toString('utf8')) as unknown;
  } catch {
    throw new TypeError('Stale sticky workflow task page token is invalid');
  }
  if (!Array.isArray(value) || value.length !== 4 || value.some(item => typeof item !== 'string') ||
    value[0] !== namespaceId || value[1] !== taskQueue || !value[2] || !value[3]) {
    throw new TypeError('Stale sticky workflow task page token is invalid');
  }
  return { workflowId: value[2], runId: value[3] };
}
