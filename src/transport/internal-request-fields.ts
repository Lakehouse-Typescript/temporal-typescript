/**
 * Fields the server adds to a public API request when one of its own components forwards or builds it. A client
 * cannot set them: the generated request types lack them, and the gRPC decoder drops unknown fields.
 */

/** Matching's ID for a forwarded poll, used to cancel exactly that poll. */
export interface ForwardedPollFields {
  matchingPollerId?: string | null | undefined;
}

/** An idempotency key that batch operations and the by-ID activity RPCs attach to the request they forward. */
export interface InternalRequestIdField {
  requestId?: string | null | undefined;
}

/** The forceScan job a rule trigger belongs to, used to reject targets from a deleted rule generation. */
export interface InternalWorkflowRuleScanJobIdField {
  workflowRuleScanJobId?: string | null | undefined;
}

/** Encoded request ID for internal operations whose protobuf request has no requestId field. */
export const internalRequestIdMetadataKey = 'temporal-internal-request-id';
/** Encoded forceScan job ID used to keep routed internal triggers bound to their originating rule. */
export const internalWorkflowRuleScanJobIdMetadataKey = 'temporal-internal-workflow-rule-scan-job-id';
/** Carries the source of an internally forwarded child or external workflow request. */
export const internalWorkflowSourceMetadataKey = 'temporal-internal-workflow-source';

/** The caller identity an internal Update (Update-with-Start) passes alongside the Update request. */
export interface InternalIdentityField {
  identity?: string | null | undefined;
}

/** The namespace that the admin service's GetSearchAttributes request carries; the frontend request has none. */
export interface AdminNamespaceField {
  namespace?: string | null | undefined;
}
