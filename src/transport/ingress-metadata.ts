import { ServerInterceptingCall, type Metadata, type ServerInterceptor } from '@grpc/grpc-js';
import {
  internalRequestIdMetadataKey,
  internalWorkflowRuleScanJobIdMetadataKey,
  internalWorkflowSourceMetadataKey,
} from './internal-request-fields.js';

/**
 * Metadata that only Temporal itself may set: the authorization layer writes the forwarded principal after it
 * authenticates a caller, and the History router manages shard-hop counts. Internal endpoints trust these values.
 */
const internalMetadataPrefixes = ['temporal-forwarded-principal-'] as const;
const internalMetadataKeys = new Set([
  'temporal-principal-type',
  'temporal-history-shard-hop',
  internalRequestIdMetadataKey,
  internalWorkflowRuleScanJobIdMetadataKey,
  internalWorkflowSourceMetadataKey,
]);

export function isInternalOnlyMetadataKey(name: string): boolean {
  const key = name.toLowerCase();
  return internalMetadataKeys.has(key) || internalMetadataPrefixes.some(prefix => key.startsWith(prefix));
}

/** Removes internal-only keys in place and returns how many keys were removed. */
export function stripInternalOnlyMetadata(metadata: Metadata): number {
  let removed = 0;
  for (const key of Object.keys(metadata.getMap())) {
    if (!isInternalOnlyMetadataKey(key)) continue;
    metadata.remove(key);
    removed += 1;
  }
  return removed;
}

/** Public-ingress interceptor that drops internal-only metadata before any handler or authorizer runs. */
export function publicIngressMetadataInterceptor(): ServerInterceptor {
  return (_methodDescriptor, call) => new ServerInterceptingCall(call, {
    start: next => next({
      onReceiveMetadata: (metadata, forward) => {
        stripInternalOnlyMetadata(metadata);
        forward(metadata);
      },
    }),
  });
}
