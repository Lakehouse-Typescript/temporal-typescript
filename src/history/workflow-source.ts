import { Metadata, status } from '@grpc/grpc-js';
import type { WorkflowKey } from '../domain.js';
import { RpcError } from '../transport/grpc.js';
import { internalWorkflowSourceMetadataKey } from '../transport/internal-request-fields.js';
import type { ExternalWorkflowRequestSource } from './workflows/workflow-service-support.js';
import { WorkflowStarts } from './workflows/workflow-start.js';

export type ChildWorkflowStartSource = NonNullable<Parameters<WorkflowStarts['startWorkflowExecution']>[2]>;

export interface InternalWorkflowSource {
  parent?: ChildWorkflowStartSource;
  external?: ExternalWorkflowRequestSource;
  childClose?: { child: WorkflowKey; initiatedEventId: number; firstExecutionRunId: string };
}

export function internalWorkflowSource(metadata: Metadata | undefined, trusted: boolean): InternalWorkflowSource | undefined {
  const value = trusted ? metadata?.get(internalWorkflowSourceMetadataKey)[0] : undefined;
  if (typeof value !== 'string' || !value) return undefined;
  try {
    const bytes = Buffer.from(value, 'base64url');
    if (bytes.toString('base64url') !== value) throw new Error('Invalid encoding');
    const source = JSON.parse(bytes.toString('utf8')) as InternalWorkflowSource;
    const parent = source.parent;
    const external = source.external;
    const childClose = source.childClose;
    if (parent && (!parent.namespaceId || !parent.namespace || !parent.workflowId || !parent.runId ||
      !Number.isSafeInteger(parent.initiatedEventId) || parent.initiatedEventId <= 0)) throw new Error('Invalid parent');
    if (external && (!external.externalWorkflowExecution?.workflowId || !external.externalWorkflowExecution.runId)) {
      throw new Error('Invalid external source');
    }
    if (childClose && (!childClose.child?.namespaceId || !childClose.child.workflowId || !childClose.child.runId ||
      !childClose.firstExecutionRunId || !Number.isSafeInteger(childClose.initiatedEventId) || childClose.initiatedEventId <= 0)) {
      throw new Error('Invalid child close');
    }
    if (!parent && !external && !childClose) throw new Error('Missing source');
    return source;
  } catch {
    throw new RpcError(status.INVALID_ARGUMENT, 'Invalid internal workflow source');
  }
}
