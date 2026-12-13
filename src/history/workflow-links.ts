import { status } from '@grpc/grpc-js';
import type { temporal as Temporal } from '@temporalio/proto';
import { temporal } from '../temporal-proto.js';
import { RpcError } from '../transport/grpc.js';

type Link = Temporal.api.common.v1.ILink;

/** The fields of a workflow request that carry Links: its own and, for a start, its completion callbacks'. */
export interface WorkflowRequestLinkFields {
  links?: Link[] | null | undefined;
  completionCallbacks?: Temporal.api.common.v1.ICallback[] | null | undefined;
}

export interface WorkflowLinkValidationLimits {
  maxLinksPerRequest: number;
  linkMaxSize: number;
}

const linkVariants = [
  'workflowEvent',
  'batchJob',
  'activity',
  'nexusOperation',
  'workflow',
  'callback',
] as const;

const executionTypes = new Set(
  Object.values(temporal.api.enums.v1.ExecutionType).filter((value): value is number => typeof value === 'number'),
);

function invalidLink(message: string): never {
  throw new RpcError(status.INVALID_ARGUMENT, message);
}

function asObject<T extends object>(value: T | null | undefined): T | undefined {
  return value && typeof value === 'object' && !Array.isArray(value) ? value : undefined;
}

/** A link's variant message, rejecting a variant that is not an object. */
function variantValue<T extends object>(value: T | null | undefined): T {
  return asObject(value) ?? invalidLink('unsupported link variant');
}

function readLinks(value: Link[] | null | undefined, context: string): Link[] {
  if (value == null) return [];
  if (!Array.isArray(value)) invalidLink(`${context} must be a list`);
  return value;
}

function encodeLink(link: Link): Uint8Array | undefined {
  try {
    return temporal.api.common.v1.Link.encode(link).finish();
  } catch {
    return undefined;
  }
}

function sameLink(left: Link, right: Link): boolean {
  const leftBytes = encodeLink(left);
  const rightBytes = encodeLink(right);
  if (!leftBytes || !rightBytes || leftBytes.length !== rightBytes.length) return false;
  return leftBytes.every((byte, index) => byte === rightBytes[index]);
}

function requireString(value: unknown, message: string): void {
  if (typeof value !== 'string' || value.length === 0) invalidLink(message);
}

function validateLink(link: Link, maxSize: number): void {
  if (!link || typeof link !== 'object' || Array.isArray(link)) {
    invalidLink('unsupported link variant');
  }

  const variants = linkVariants.filter(variant => link[variant] != null);
  if (variants.length !== 1) invalidLink('unsupported link variant');

  const serialized = encodeLink(link);
  if (!serialized) invalidLink('link has invalid protobuf fields');
  if (serialized.length > maxSize) {
    invalidLink(`link exceeds allowed size of ${maxSize}, got ${serialized.length}`);
  }

  const variant = variants[0]!;
  switch (variant) {
    case 'workflowEvent': {
      const value = variantValue(link.workflowEvent);
      requireString(value.namespace, 'workflow event link must not have an empty namespace field');
      requireString(value.workflowId, 'workflow event link must not have an empty workflow ID field');
      requireString(value.runId, 'workflow event link must not have an empty run ID field');
      const eventRef = asObject(value.eventRef);
      const eventType = Number(eventRef?.eventType ?? 0);
      let eventIdIsNonZero: boolean;
      try {
        eventIdIsNonZero = BigInt(String(eventRef?.eventId ?? 0)) !== 0n;
      } catch {
        eventIdIsNonZero = true;
      }
      if (eventType === 0 && eventIdIsNonZero) {
        invalidLink('workflow event link ref cannot have an unspecified event type and a non-zero event ID');
      }
      if (value.requestIdRef != null) {
        const requestIdRef = asObject(value.requestIdRef);
        requireString(requestIdRef?.requestId, 'workflow event request ID ref must not have an empty request ID');
        if (Number(requestIdRef?.eventType ?? 0) === 0) {
          invalidLink('workflow event request ID ref must not have an unspecified event type');
        }
      }
      return;
    }
    case 'batchJob': {
      const value = variantValue(link.batchJob);
      requireString(value.jobId, 'batch job link must not have an empty job ID');
      return;
    }
    case 'callback': {
      const value = variantValue(link.callback);
      requireString(value.namespace, 'callback link must have a namespace');
      const execution = asObject(value.execution);
      if (!execution) invalidLink('callback link must have an execution');
      const executionType = Number(execution.type ?? 0);
      if (executionType === 0) invalidLink('callback link execution must have a type');
      if (!executionTypes.has(executionType)) invalidLink('callback link execution type is unknown');
      requireString(execution.businessId, 'callback link execution must have a business ID');
      requireString(execution.runId, 'callback link execution must have a run ID');
      requireString(value.requestId, 'callback link must have a request ID');
      return;
    }
    case 'nexusOperation': {
      const value = variantValue(link.nexusOperation);
      requireString(value.namespace, 'nexus operation link must not have an empty namespace field');
      requireString(value.operationId, 'nexus operation link must not have an empty operation ID field');
      requireString(value.runId, 'nexus operation link must not have an empty run ID field');
      return;
    }
    case 'activity': {
      const value = variantValue(link.activity);
      requireString(value.namespace, 'activity link must not have an empty namespace field');
      requireString(value.activityId, 'activity link must not have an empty activity ID field');
      requireString(value.runId, 'activity link must not have an empty run ID field');
      return;
    }
    case 'workflow': {
      const value = variantValue(link.workflow);
      requireString(value.namespace, 'workflow link must not have an empty namespace field');
      requireString(value.workflowId, 'workflow link must not have an empty workflow ID field');
      requireString(value.runId, 'workflow link must not have an empty run ID field');
      return;
    }
  }
}

export function validateWorkflowRequestLinks(
  request: WorkflowRequestLinkFields,
  limits: WorkflowLinkValidationLimits,
): void {
  const links = readLinks(request.links, 'links');
  const callbacks = request.completionCallbacks == null ? [] : request.completionCallbacks;
  if (!Array.isArray(callbacks)) invalidLink('completionCallbacks must be a list');

  const callbackLinks = callbacks.map((callback, index) => {
    const callbackObject = asObject(callback);
    if (!callbackObject) invalidLink(`completionCallbacks[${index}] must be a callback object`);
    return readLinks(callbackObject.links, `completionCallbacks[${index}].links`);
  });

  const nexusCallbackLinks = callbacks.flatMap((callback, index) => {
    const callbackObject = asObject(callback)!;
    return callbackObject.nexus == null ? [] : callbackLinks[index]!;
  });
  const deduplicatedLinks = links.filter(link =>
    !nexusCallbackLinks.some(callbackLink => sameLink(link, callbackLink)));
  if (deduplicatedLinks.length !== links.length) request.links = deduplicatedLinks;

  const linkCount = deduplicatedLinks.length + callbackLinks.reduce((total, items) => total + items.length, 0);
  if (linkCount > limits.maxLinksPerRequest) {
    invalidLink(`cannot attach more than ${limits.maxLinksPerRequest} links per request, got ${linkCount}`);
  }

  for (const link of deduplicatedLinks) validateLink(link, limits.linkMaxSize);
  for (const linksForCallback of callbackLinks) {
    for (const link of linksForCallback) validateLink(link, limits.linkMaxSize);
  }
}
