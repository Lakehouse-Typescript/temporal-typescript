import type { temporal as Temporal } from '@temporalio/proto';
import { temporal } from '../../temporal-proto.js';
import { nexusMaxResponseBytes, nexusRequestTimeoutMs } from '../../config/runtime-settings.js';
import type { LeasedTask, WorkflowKey, WorkflowRecord } from '../../domain.js';
import { decodeHistoryEvent, durationMilliseconds, eventAttributes, EventType, historyEventId } from '../events.js';
import { exactHostAllowList } from '../../transport/ssrf-guard.js';
import { callbackAddressPatternMatchesUrl } from '../workflow-task-completion-pagination.js';
import { historyEventType, timestampMilliseconds } from '../workflow-service-helpers.js';
import { parseNexusMediaType } from './nexus-media-type.js';
import {
  internalNexusHttpCallbackHeadersField,
  internalNexusHttpLinksField,
  internalNexusHttpCallbackUrlField,
  NEXUS_FAILURE_MAX_DEPTH,
  type NexusFailure,
  type NexusOperationScheduledAttributes,
  nexusOperationStarted,
} from './nexus-history.js';
import { nexusLinksFromLinks } from './nexus-links.js';

/**
 * Pure helpers for the Nexus HTTP protocol as the History service speaks it, in both directions:
 * the `NexusHttpResponse` shape returned to inbound HTTP callers, handler-error and operation-error
 * response bodies, `Request-Timeout` / `Operation-Timeout` parsing, `Nexus-Link` header encoding and
 * decoding, mapping HTTP statuses to handler error types (and back), converting Nexus failure JSON to
 * Temporal failures for outbound requests to external endpoints, bounded response-body reading, and
 * the `nx1.` operation tokens handed to inbound callers of worker endpoints.
 *
 * Invariants:
 * - Response bodies from external endpoints and callbacks are read with a byte cap
 *   (TEMPORAL_NEXUS_MAX_RESPONSE_BYTES); exceeding it raises a RangeError, which callers treat as a
 *   non-retryable, non-circuit-breaking outcome.
 * - Request timeouts are capped at 5 minutes, whether parsed from a header or derived from the
 *   operation's schedule-to-start / schedule-to-close deadlines.
 * - Internal callback header fields stored on the scheduled event are never forwarded to workers.
 * - External endpoints may be reached at a non-public address only when a
 *   TEMPORAL_NEXUS_EXTERNAL_ENDPOINT_ALLOWED_ADDRESSES rule names the host exactly
 *   (`nexusExternalExactHosts`); wildcard rules are refused when the variable is parsed.
 */

export interface NexusHttpResponse {
  statusCode: number;
  headers: Record<string, string>;
  body: Uint8Array;
}

/**
 * A Nexus failure as JSON: the body of a Nexus error response, a failure callback, or one this server sends. Every
 * field is as the sender wrote it, so each is read defensively.
 */
export interface NexusFailureJson {
  message?: unknown;
  stackTrace?: unknown;
  metadata?: Record<string, unknown> | null;
  details?: unknown;
  cause?: unknown;
}

/** Parses TEMPORAL_NEXUS_CALLBACK_ALLOWED_ORIGINS: the origins inbound endpoint requests may name as callbacks. */
export function nexusCallbackAllowedOriginsFromEnvironment(): ReadonlySet<string> {
  const values = (process.env.TEMPORAL_NEXUS_CALLBACK_ALLOWED_ORIGINS ?? '')
    .split(',').map(value => value.trim()).filter(Boolean);
  const origins = new Set<string>();
  for (const value of values) {
    let parsed: URL;
    try {
      parsed = new URL(value);
    } catch (error) {
      throw new Error(`TEMPORAL_NEXUS_CALLBACK_ALLOWED_ORIGINS contains an invalid origin: ${value}`, { cause: error });
    }
    if (!['http:', 'https:'].includes(parsed.protocol) || parsed.username || parsed.password ||
      parsed.pathname !== '/' || parsed.search || parsed.hash) {
      throw new Error(`TEMPORAL_NEXUS_CALLBACK_ALLOWED_ORIGINS entries must be HTTP(S) origins: ${value}`);
    }
    origins.add(parsed.origin);
  }
  return origins;
}

export const nexusExternalAllowedAddressesVariable = 'TEMPORAL_NEXUS_EXTERNAL_ENDPOINT_ALLOWED_ADDRESSES';

/**
 * Parses TEMPORAL_NEXUS_EXTERNAL_ENDPOINT_ALLOWED_ADDRESSES: the hosts Nexus external endpoints may reach even though
 * they resolve to private, loopback, link-local or other non-public addresses. Entries use the callback allow-list
 * syntax (`10.0.0.5:8443`, `nexus.internal:*`, `[fd00::1]:443`); a scheme or path is ignored. Public destinations
 * need no entry, so a rule whose host part has a wildcard could never take effect and is rejected.
 */
export function nexusExternalAllowedAddressesFromEnvironment(
  env: Readonly<Record<string, string | undefined>> = process.env,
): string[] {
  const patterns: string[] = [];
  for (const rawPattern of (env[nexusExternalAllowedAddressesVariable] ?? '').split(',')) {
    const pattern = rawPattern.trim().toLowerCase().replace(/^[a-z][a-z0-9+.-]*:\/\//, '').split('/')[0] ?? '';
    if (!pattern) continue;
    if (exactHostAllowList([pattern]).size === 0) {
      throw new Error(`${nexusExternalAllowedAddressesVariable} entry ${JSON.stringify(rawPattern.trim())} does not name ` +
        'a host exactly; wildcard rules never permit non-public addresses, so list each host');
    }
    patterns.push(pattern);
  }
  return patterns;
}

/**
 * The hosts, from `patterns` that match the URL's host and port, that the request may reach at a non-public address.
 * A pattern without a port matches the scheme's default port, and `host:*` matches any port, as for callbacks.
 */
export function nexusExternalExactHosts(patterns: readonly string[], url: URL): Set<string> {
  return exactHostAllowList(patterns.filter(pattern => callbackAddressPatternMatchesUrl(pattern, url)));
}

export function nexusExternalRequestTimeout(
  task: LeasedTask,
  scheduled: Pick<NexusOperationScheduledAttributes, 'scheduleToStartTimeout' | 'scheduleToCloseTimeout'>,
  history: Uint8Array[],
): number {
  const values = [nexusRequestTimeoutMs()];
  const scheduledEvent = history.find(data => historyEventId(data) === task.scheduledEventId);
  if (scheduledEvent) {
    const scheduledAt = timestampMilliseconds(decodeHistoryEvent(scheduledEvent).eventTime);
    const scheduleToStart = durationMilliseconds(scheduled.scheduleToStartTimeout);
    const scheduleToClose = durationMilliseconds(scheduled.scheduleToCloseTimeout);
    if (scheduleToStart > 0) values.push(Math.max(1, scheduledAt + scheduleToStart - Date.now()));
    if (scheduleToClose > 0) values.push(Math.max(1, scheduledAt + scheduleToClose - Date.now()));
  }
  return Math.max(1, Math.min(300_000, ...values));
}

export function nexusExternalTaskLeaseMs(): number {
  return Math.max(30_000, nexusRequestTimeoutMs() + 5_000);
}

export async function readNexusHttpResponseBody(response: Response): Promise<Uint8Array> {
  if (!response.body) return new Uint8Array();
  const maxBytes = nexusMaxResponseBytes();
  const reader = response.body.getReader();
  const chunks: Uint8Array[] = [];
  let size = 0;
  try {
    for (;;) {
      const { done, value } = await reader.read();
      if (done) break;
      size += value.byteLength;
      if (size > maxBytes) {
        await reader.cancel().catch(() => undefined);
        throw new RangeError(`Nexus HTTP response exceeds ${maxBytes} byte limit`);
      }
      chunks.push(value);
    }
  } finally {
    reader.releaseLock();
  }
  const body = new Uint8Array(size);
  let offset = 0;
  for (const chunk of chunks) {
    body.set(chunk, offset);
    offset += chunk.byteLength;
  }
  return body;
}

/** Read the Nexus content headers carried by HTTP Content-* headers. */
export function nexusHttpContentHeaders(headers: Headers | Record<string, string>): Record<string, string> {
  const entries = headers instanceof Headers ? [...headers.entries()] : Object.entries(headers);
  return Object.fromEntries(entries.map(([name, value]) => [name.toLowerCase(), value] as const)
    .filter(([name]) => name.startsWith('content-') && !['content-type', 'content-length', 'content-encoding'].includes(name))
    .map(([name, value]) => [name.slice('content-'.length), value]));
}

export function nexusHttpPayload(
  data: Uint8Array,
  contentType: string,
  contentHeaders: Record<string, string> = {},
): Temporal.api.common.v1.IPayload {
  // Node exposes HTTP header bytes as Latin-1 strings. Header names come from the peer, so `__proto__` must be a plain key.
  const metadata = Object.create(null) as Record<string, Uint8Array>;
  const encoded = (encoding: string, messageType?: Uint8Array): Temporal.api.common.v1.IPayload => {
    metadata.encoding = Buffer.from(encoding);
    if (messageType) metadata.messageType = Buffer.from(messageType);
    return { metadata, data };
  };
  if (Object.keys(contentHeaders).length) {
    for (const [key, value] of Object.entries(contentHeaders)) metadata[key] = Buffer.from(value, 'latin1');
    if (contentType) metadata.type = Buffer.from(contentType, 'latin1');
    return encoded('unknown/nexus-content');
  }
  if (!contentType && !data.length) return encoded('binary/null');
  const mediaType = contentType ? parseNexusMediaType(contentType) : undefined;
  if (mediaType) {
    const params = mediaType.parameters;
    const count = params.size;
    const messageType = params.get('message-type');
    switch (mediaType.essence) {
      case 'application/x-temporal-payload': return temporal.api.common.v1.Payload.decode(data);
      case 'application/json':
        if (!count) return encoded('json/plain');
        if (count === 2 && params.get('format')?.equals(Buffer.from('protobuf')) && messageType?.length) {
          return encoded('json/protobuf', messageType);
        }
        break;
      case 'application/x-protobuf':
        if (count === 1 && messageType?.length) return encoded('binary/protobuf', messageType);
        break;
      case 'application/octet-stream':
        if (!count) return encoded('binary/plain');
        break;
    }
  }
  if (contentType) metadata.type = Buffer.from(contentType, 'latin1');
  return encoded('unknown/nexus-content');
}

/** Content headers with a meaning of their own, which payload metadata must not set under any letter case. */
const reservedNexusContentHeaders = new Set(['encoding', 'length', 'type']);

/** Whether `value` can be sent as an HTTP header value: Latin-1 without control characters other than tab. */
export function isNexusHttpHeaderValue(value: string): boolean {
  return [...value].every(character => {
    const code = character.charCodeAt(0);
    return code === 9 || (code >= 32 && code !== 127 && code <= 255);
  });
}

/** Serialize a Temporal payload for a Nexus HTTP request or response. */
export function nexusPayloadHttpContent(payload: Temporal.api.common.v1.IPayload | null | undefined): {
  body: Uint8Array;
  contentType: string;
  headers?: Record<string, string>;
} {
  if (!payload) return { body: new Uint8Array(), contentType: '' };
  const metadata = payload.metadata ?? {};
  const value = (key: string): string => Buffer.from(metadata[key] ?? []).toString('latin1');
  const isHeaderValue = (key: string): boolean => isNexusHttpHeaderValue(value(key));
  const encoding = value('encoding');
  const body = payload.data ?? new Uint8Array();
  const keys = Object.keys(metadata);
  const legacyType = value('content-type');
  if (legacyType && isHeaderValue('content-type') && keys.every(key => key === 'encoding' || key === 'content-type')) {
    return { body, contentType: legacyType };
  }
  if (encoding === 'unknown/nexus-content') {
    const extra = keys.filter(key => key !== 'encoding' && key !== 'type').map(key => ({ key, name: key.toLowerCase() }));
    if (isHeaderValue('type') && new Set(extra.map(({ name }) => name)).size === extra.length &&
      extra.every(({ key, name }) => /^[a-z0-9!#$%&'*+.^_|~-]+$/.test(name) &&
        !reservedNexusContentHeaders.has(name) && isHeaderValue(key))) {
      const headers = Object.fromEntries(extra.map(({ key, name }) => [`content-${name}`, value(key)]));
      return { body, contentType: value('type'), ...(extra.length ? { headers } : {}) };
    }
  }
  if (keys.length === 1) {
    if (encoding === 'json/plain') return { body, contentType: 'application/json' };
    if (encoding === 'binary/plain') return { body, contentType: 'application/octet-stream' };
    if (encoding === 'binary/null') return { body, contentType: '' };
  }
  const messageType = value('messageType');
  if (keys.length === 2 && messageType && isHeaderValue('messageType')) {
    const quoted = JSON.stringify(messageType);
    if (encoding === 'json/protobuf') return { body, contentType: `application/json; format=protobuf; message-type=${quoted}` };
    if (encoding === 'binary/protobuf') return { body, contentType: `application/x-protobuf; message-type=${quoted}` };
  }
  return {
    body: temporal.api.common.v1.Payload.encode(payload).finish(),
    contentType: 'application/x-temporal-payload',
  };
}

export function nexusExternalFailureFromJson(value: NexusFailureJson): NexusFailure {
  // Temporal marks its operation wrapper so the original failure can be restored for the caller.
  for (let depth = 0; depth < NEXUS_FAILURE_MAX_DEPTH && value.metadata?.['unwrap-error'] === 'true' &&
    value.cause && typeof value.cause === 'object' && !Array.isArray(value.cause); depth++) {
    value = value.cause as NexusFailureJson;
  }
  const root = nexusExternalFailureNodeFromJson(value);
  let target = root;
  let current = value;
  for (let depth = 1; depth < NEXUS_FAILURE_MAX_DEPTH; depth++) {
    const cause = current.cause;
    if (!cause || typeof cause !== 'object') break;
    const next = nexusExternalFailureNodeFromJson(cause as NexusFailureJson);
    target.cause = next;
    target = next;
    current = cause as NexusFailureJson;
  }
  return root;
}

/** Encode a Temporal failure using the Nexus SDK's Temporal failure representation. */
export function nexusTemporalFailureToJson(failure: Temporal.api.failure.v1.IFailure): NexusFailureJson {
  const toNode = (current: Temporal.api.failure.v1.IFailure): NexusFailureJson => {
    const { message, stackTrace, cause: _cause, ...fields } = current;
    const handler = current.nexusHandlerFailureInfo;
    if (handler) {
      const behavior = Number(handler.retryBehavior ?? 0);
      const encoded = current.encodedAttributes;
      const payload = temporal.api.common.v1.Payload;
      const encodedAttributes = encoded
        ? Buffer.from(JSON.stringify(payload.toObject(payload.fromObject(encoded), { bytes: String }))).toString('base64url')
        : undefined;
      return { metadata: { type: 'nexus.HandlerError' }, message: message ?? '', ...(stackTrace ? { stackTrace } : {}),
        details: { type: handler.type, ...(behavior === 1 || behavior === 2 ? { retryableOverride: behavior === 1 } : {}),
          ...(encodedAttributes ? { encodedAttributes } : {}) } };
    }
    const type = temporal.api.failure.v1.Failure;
    const details = type.toObject(type.decode(type.encode(fields).finish()), { bytes: String, longs: String, enums: String });
    const delay = details.applicationFailureInfo?.nextRetryDelay;
    if (delay) details.applicationFailureInfo.nextRetryDelay = nexusDurationToJson(delay);
    return { metadata: { type: 'temporal.api.failure.v1.Failure' }, message: message ?? '',
      ...(stackTrace ? { stackTrace } : {}), details };
  };
  const root = toNode(failure);
  let target = root;
  let current = failure.cause;
  for (let depth = 1; current && depth < NEXUS_FAILURE_MAX_DEPTH; depth++) {
    const next = toNode(current);
    target.cause = next;
    target = next;
    current = current.cause;
  }
  return root;
}

/** Protobuf JSON represents Duration as a string with 0, 3, 6, or 9 fractional digits. */
function nexusDurationToJson(duration: { seconds?: unknown; nanos?: unknown }): string {
  const seconds = Number(String(duration.seconds ?? 0));
  const nanos = Number(duration.nanos ?? 0);
  if (!Number.isSafeInteger(seconds) || Math.abs(seconds) > 315_576_000_000 ||
    !Number.isInteger(nanos) || Math.abs(nanos) > 999_999_999 ||
    seconds > 0 && nanos < 0 || seconds < 0 && nanos > 0) {
    throw new Error('Invalid Temporal failure duration');
  }
  const negative = seconds < 0 || nanos < 0;
  const fraction = String(Math.abs(nanos)).padStart(9, '0');
  const digits = nanos === 0 ? '' : nanos % 1_000_000 === 0 ? fraction.slice(0, 3)
    : nanos % 1_000 === 0 ? fraction.slice(0, 6) : fraction;
  return `${negative ? '-' : ''}${Math.abs(seconds)}${digits ? `.${digits}` : ''}s`;
}

function nexusDurationFromJson(value: unknown): { seconds: number; nanos: number } {
  const match = typeof value === 'string' ? /^(-)?(\d+)(?:\.(\d{1,9}))?s$/.exec(value) : null;
  if (!match) throw new Error('Invalid Temporal failure duration');
  const sign = match[1] ? -1 : 1;
  const seconds = Number(match[2]) * sign;
  const nanos = Number((match[3] ?? '').padEnd(9, '0')) * sign;
  if (!Number.isSafeInteger(seconds) || Math.abs(seconds) > 315_576_000_000 ||
    Math.abs(nanos) > 999_999_999 || seconds > 0 && nanos < 0 || seconds < 0 && nanos > 0) {
    throw new Error('Invalid Temporal failure duration');
  }
  return { seconds, nanos };
}

export function nexusProtoFailureToJson(failure: Temporal.api.nexus.v1.IFailure): NexusFailureJson {
  const root: NexusFailureJson = { message: failure.message ?? '', stackTrace: failure.stackTrace ?? '' };
  let target = root;
  let current: Temporal.api.nexus.v1.IFailure | null | undefined = failure;
  for (let depth = 0; current && depth < NEXUS_FAILURE_MAX_DEPTH; depth++) {
    target.message = current.message ?? '';
    target.stackTrace = current.stackTrace ?? '';
    target.metadata = current.metadata ?? null;
    if (current.details?.length) target.details = JSON.parse(Buffer.from(current.details).toString('utf8'));
    current = current.cause;
    if (current) {
      const next: NexusFailureJson = {};
      target.cause = next;
      target = next;
    }
  }
  return root;
}

function nexusExternalFailureNodeFromJson(value: NexusFailureJson): NexusFailure {
  const metadata = nexusFailureJsonObject(value.metadata);
  const details = nexusFailureJsonObject(value.details);
  const failureType = String(metadata?.type ?? '');
  if (failureType === 'temporal.api.failure.v1.Failure') {
    if (!details || typeof details !== 'object' || Array.isArray(details)) throw new Error('Invalid Temporal failure');
    const type = temporal.api.failure.v1.Failure;
    const normalized = { ...details } as Record<string, unknown>;
    const application = normalized.applicationFailureInfo;
    if (application && typeof application === 'object' && 'nextRetryDelay' in application &&
      typeof application.nextRetryDelay === 'string') {
      normalized.applicationFailureInfo = { ...application, nextRetryDelay: nexusDurationFromJson(application.nextRetryDelay) };
    }
    const failure = type.decode(type.encode(type.fromObject(normalized)).finish());
    failure.message = String(value.message ?? '');
    failure.stackTrace = String(value.stackTrace ?? '');
    delete failure.cause;
    return failure;
  }
  if (failureType === 'nexus.OperationError') {
    return {
      message: String(value.message ?? ''),
      ...(value.stackTrace ? { stackTrace: String(value.stackTrace) } : {}),
      ...(String(details?.state ?? '').toLowerCase() === 'canceled'
        ? { canceledFailureInfo: {} }
        : { applicationFailureInfo: { type: 'OperationError', nonRetryable: true } }),
    };
  }
  const handlerType = String(details?.type ?? '');
  const isHandler = String(metadata?.type ?? '').toLowerCase() === 'nexus.handlererror' && handlerType;
  const retryOverride = typeof details?.retryableOverride === 'boolean' ? details.retryableOverride : undefined;
  const retryBehavior = retryOverride === undefined ? undefined : retryOverride
    ? temporal.api.enums.v1.NexusHandlerErrorRetryBehavior.NEXUS_HANDLER_ERROR_RETRY_BEHAVIOR_RETRYABLE
    : temporal.api.enums.v1.NexusHandlerErrorRetryBehavior.NEXUS_HANDLER_ERROR_RETRY_BEHAVIOR_NON_RETRYABLE;
  const encodedAttributes = isHandler && typeof details?.encodedAttributes === 'string' && details.encodedAttributes
    ? temporal.api.common.v1.Payload.fromObject(JSON.parse(Buffer.from(details.encodedAttributes, 'base64url').toString('utf8')))
    : undefined;
  const hasMetadata = metadata !== undefined && Object.keys(metadata).length > 0;
  const hasDetails = value.details !== undefined;
  const hasCause = value.cause !== undefined;
  const nexusFailureDetails = !isHandler && (hasMetadata || hasDetails)
    ? Buffer.from(JSON.stringify({
      ...(hasMetadata ? { metadata } : {}),
      ...(hasDetails ? { details: value.details } : {}),
      ...(hasCause ? { cause: value.cause } : {}),
    }))
    : undefined;
  return {
    message: String(value.message ?? ''),
    ...(value.stackTrace ? { stackTrace: String(value.stackTrace) } : {}),
    ...(encodedAttributes ? { encodedAttributes } : {}),
    ...(isHandler ? {
      nexusHandlerFailureInfo: {
        type: handlerType,
        ...(retryBehavior !== undefined ? { retryBehavior } : {}),
      },
    } : {
      ...(nexusFailureDetails ? {
        applicationFailureInfo: {
          type: 'NexusFailure',
          details: {
            payloads: [{ metadata: { encoding: Buffer.from('json/plain') }, data: nexusFailureDetails }],
          },
        },
      } : {}),
    }),
  };
}

function nexusFailureJsonObject(value: unknown): Record<string, unknown> | undefined {
  return value !== null && typeof value === 'object' && !Array.isArray(value)
    ? value as Record<string, unknown>
    : undefined;
}

export function nexusExternalHandlerFailure(
  httpStatus: number,
  value?: NexusFailureJson,
  retryableOverride?: boolean,
  fallbackMessage = '',
): NexusFailure {
  const details = nexusFailureJsonObject(value?.details);
  const type = String(details?.type ?? nexusHandlerTypeForStatus(httpStatus));
  const override = typeof details?.retryableOverride === 'boolean' ? details.retryableOverride : retryableOverride;
  const retryBehavior = override === undefined ? undefined : override
    ? temporal.api.enums.v1.NexusHandlerErrorRetryBehavior.NEXUS_HANDLER_ERROR_RETRY_BEHAVIOR_RETRYABLE
    : temporal.api.enums.v1.NexusHandlerErrorRetryBehavior.NEXUS_HANDLER_ERROR_RETRY_BEHAVIOR_NON_RETRYABLE;
  const parsedFailure = nexusExternalFailureFromJson(value ?? { message: fallbackMessage || `Nexus endpoint returned HTTP ${httpStatus}` });
  const failure: NexusFailure = { ...parsedFailure };
  delete failure.applicationFailureInfo;
  return {
    ...failure,
    nexusHandlerFailureInfo: { type, ...(retryBehavior !== undefined ? { retryBehavior } : {}) },
  };
}

function nexusHandlerTypeForStatus(httpStatus: number): string {
  switch (httpStatus) {
    case 400: return 'BAD_REQUEST';
    case 401: return 'UNAUTHENTICATED';
    case 403: return 'UNAUTHORIZED';
    case 404: return 'NOT_FOUND';
    case 408: return 'REQUEST_TIMEOUT';
    case 409: return 'CONFLICT';
    case 429: return 'RESOURCE_EXHAUSTED';
    case 500: return 'INTERNAL';
    case 501: return 'NOT_IMPLEMENTED';
    case 503: return 'UNAVAILABLE';
    case 520: return 'UPSTREAM_TIMEOUT';
    default: return httpStatus >= 500 ? 'INTERNAL' : 'BAD_REQUEST';
  }
}

export function nexusHttpRetryableOverride(response: Response): boolean | undefined {
  const value = response.headers.get('Nexus-Request-Retryable')?.trim().toLowerCase();
  return value === 'true' ? true : value === 'false' ? false : undefined;
}

export function nexusCallbackUrl(namespace: string, baseUrl?: string): string {
  const callbackBase = baseUrl ?? process.env.TEMPORAL_NEXUS_CALLBACK_URL ??
    `http://127.0.0.1:${process.env.TEMPORAL_HTTP_PORT ?? '7243'}`;
  return new URL(`/namespaces/${encodeURIComponent(namespace)}/nexus/callback`, callbackBase).toString();
}

export function nexusHttpResponseFromDirectDispatch(
  response: Temporal.api.nexus.v1.IResponse | null | undefined,
  failure?: NexusFailure,
): NexusHttpResponse {
  if (failure) return nexusHttpResponseFromDirectFailure(failure);
  if (response?.cancelOperation) return { statusCode: 202, headers: {}, body: new Uint8Array() };

  const start = response?.startOperation;
  if (start?.syncSuccess) {
    const syncSuccess = start.syncSuccess;
    const { body, contentType, headers } = nexusPayloadHttpContent(syncSuccess.payload);
    const linkHeader = nexusHttpLinkHeader(syncSuccess.links);
    return {
      statusCode: 200,
      headers: {
        'nexus-operation-state': 'succeeded',
        ...headers,
        ...(contentType ? { 'content-type': contentType } : {}),
        ...(linkHeader ? { 'nexus-link': linkHeader } : {}),
      },
      body,
    };
  }
  if (start?.asyncSuccess) {
    const asyncSuccess = start.asyncSuccess;
    const token = String(asyncSuccess.operationToken ?? asyncSuccess.operationId ?? '');
    if (!token) return nexusHttpError(500, 'INTERNAL', 'Nexus worker returned an empty operation token');
    const linkHeader = nexusHttpLinkHeader(asyncSuccess.links);
    return {
      statusCode: 201,
      headers: {
        'content-type': 'application/json',
        'nexus-operation-state': 'running',
        ...(linkHeader ? { 'nexus-link': linkHeader } : {}),
      },
      body: Buffer.from(JSON.stringify({ token, state: 'running' })),
    };
  }
  const operationError = start?.operationError;
  if (operationError) {
    const operationFailure = operationError.failure;
    const state = String(operationError.operationState || 'failed').toLowerCase();
    if (state !== 'failed' && state !== 'canceled') {
      return nexusHttpError(500, 'INTERNAL', 'Nexus worker returned an invalid operation state');
    }
    const cause = operationFailure ? nexusProtoFailureToJson(operationFailure) : undefined;
    return {
      statusCode: 424,
      headers: { 'content-type': 'application/json', 'nexus-operation-state': state },
      body: Buffer.from(JSON.stringify({
        metadata: { type: 'nexus.OperationError', 'unwrap-error': 'true' },
        message: String(operationFailure?.message ?? `Nexus operation ${state}`),
        ...(operationFailure?.stackTrace ? { stackTrace: operationFailure.stackTrace } : {}),
        ...(cause ? { cause } : {}),
        details: { state },
      })),
    };
  }
  const startFailure = start?.failure;
  if (startFailure) {
    // A failure in the start response is the operation's result. Task failures use the separate failure arm.
    const state = startFailure.canceledFailureInfo ? 'canceled' : 'failed';
    return {
      statusCode: 424,
      headers: { 'content-type': 'application/json', 'nexus-operation-state': state },
      body: Buffer.from(JSON.stringify({
        metadata: { type: 'nexus.OperationError', 'unwrap-error': 'true' },
        message: 'operation error',
        cause: nexusTemporalFailureToJson(startFailure),
        details: { state },
      })),
    };
  }
  return nexusHttpError(500, 'INTERNAL', 'Nexus worker returned an empty response');
}

export function nexusHttpLinksFromHeader(value: string | undefined): Temporal.api.nexus.v1.ILink[] {
  if (!value) return [];
  const entries: string[] = [];
  let current = '';
  let inUri = false;
  let inQuote = false;
  let escaped = false;
  for (const character of value) {
    if (escaped) {
      current += character;
      escaped = false;
      continue;
    }
    if (character === '\\' && inQuote) {
      current += character;
      escaped = true;
      continue;
    }
    if (character === '"' && !inUri) inQuote = !inQuote;
    else if (character === '<' && !inQuote) inUri = true;
    else if (character === '>' && !inQuote) inUri = false;
    if (character === ',' && !inUri && !inQuote) {
      if (current.trim()) entries.push(current.trim());
      current = '';
    } else {
      current += character;
    }
  }
  if (inUri || inQuote || escaped) throw new Error('Nexus-Link header is malformed');
  if (current.trim()) entries.push(current.trim());

  return entries.map(entry => {
    const match = /^<([^<>]+)>(.*)$/.exec(entry);
    if (!match) throw new Error('Nexus-Link header must use <url>; type="..." syntax');
    const typeMatch = /(?:^|;)\s*type\s*=\s*(?:"((?:\\.|[^"])*)"|([^;\s,]+))/i.exec(match[2] ?? '');
    const type = (typeMatch?.[1] ?? typeMatch?.[2] ?? '').replace(/\\(.)/g, '$1');
    if (!type) throw new Error('Each Nexus-Link must include a type parameter');
    return { url: match[1]!, type };
  });
}

export function nexusHttpLinkHeader(value: readonly Temporal.api.nexus.v1.ILink[] | null | undefined): string | undefined {
  if (!Array.isArray(value)) return undefined;
  const entries = value.flatMap((link: Temporal.api.nexus.v1.ILink | undefined) => {
    const url = String(link?.url ?? '');
    const type = String(link?.type ?? '');
    if (!url || !type || /[<>]/.test(url) || !isNexusHttpHeaderValue(url) || !isNexusHttpHeaderValue(type)) return [];
    const escapedType = type.replace(/\\/g, '\\\\').replace(/"/g, '\\"');
    return [`<${url}>; type="${escapedType}"`];
  });
  return entries.length ? entries.join(', ') : undefined;
}

function nexusHttpResponseFromDirectFailure(failure: NexusFailure): NexusHttpResponse {
  const handlerFailure = nexusHttpFindHandlerFailure(failure);
  if (!handlerFailure) {
    return nexusHttpError(500, 'INTERNAL', String(failure.message ?? 'Nexus worker failed'));
  }
  const retryBehavior = Number(handlerFailure.retryBehavior ?? 0);
  const retryable = retryBehavior === 1 ? true : retryBehavior === 2 ? false : undefined;
  if (failure.nexusHandlerFailureInfo) {
    return {
      statusCode: nexusHttpStatusForHandlerType(String(handlerFailure.type ?? 'INTERNAL')),
      headers: { 'content-type': 'application/json' },
      body: Buffer.from(JSON.stringify(nexusTemporalFailureToJson(temporal.api.failure.v1.Failure.fromObject(failure)))),
    };
  }
  return nexusHttpError(
    nexusHttpStatusForHandlerType(String(handlerFailure.type ?? 'INTERNAL')),
    String(handlerFailure.type ?? 'INTERNAL'),
    String(failure.message ?? 'Nexus worker failed'),
    retryable,
  );
}

export function nexusHttpDuration(value: string | undefined, fallbackMs: number): number {
  if (!value) return fallbackMs;
  const match = /^\s*(\d+(?:\.\d+)?)\s*(ms|s|m)\s*$/i.exec(value);
  if (!match) throw new Error('Nexus timeout must use a value such as 250ms, 5s, or 2m');
  const amount = Number(match[1]);
  const multiplier = match[2]?.toLowerCase() === 'm' ? 60_000 : match[2]?.toLowerCase() === 's' ? 1000 : 1;
  const milliseconds = Math.ceil(amount * multiplier);
  if (!Number.isFinite(milliseconds) || milliseconds <= 0) throw new Error('Nexus timeout must be greater than zero');
  return Math.min(300_000, milliseconds);
}

/** Applies the configured server maximum to the Request-Timeout chosen by an HTTP Nexus client. */
export function nexusHttpRequestTimeoutMs(value: string | undefined): number {
  const maximumTimeoutMs = nexusRequestTimeoutMs();
  return Math.min(maximumTimeoutMs, nexusHttpDuration(value, maximumTimeoutMs));
}

export function nexusHttpError(statusCode: number, type: string, message: string, retryable?: boolean): NexusHttpResponse {
  return {
    statusCode,
    headers: { 'content-type': 'application/json' },
    body: Buffer.from(JSON.stringify({
      metadata: { type: 'nexus.HandlerError' },
      message,
      details: { type, ...(retryable !== undefined ? { retryableOverride: retryable } : {}) },
    })),
  };
}

export function nexusHttpOperationToken(key: WorkflowKey, scheduledEventId: number, endpointId: string): string {
  const value = Buffer.from(JSON.stringify({
    version: 1,
    namespaceId: key.namespaceId,
    workflowId: key.workflowId,
    runId: key.runId,
    scheduledEventId,
    endpointId,
  })).toString('base64url');
  return `nx1.${value}`;
}

/** The links that the operation's handler returned when it started the operation. */
export function nexusOperationStartedLinks(history: readonly Uint8Array[], scheduledEventId: number): Temporal.api.nexus.v1.ILink[] {
  const event = history.find(data => historyEventType(data) === EventType.EVENT_TYPE_NEXUS_OPERATION_STARTED &&
    Number(eventAttributes(data, 'nexusOperationStartedEventAttributes')?.scheduledEventId ?? 0) === scheduledEventId);
  return event ? nexusLinksFromLinks(decodeHistoryEvent(event).links) : [];
}

export function nexusHttpResponseFromHistory(
  record: WorkflowRecord | undefined,
  history: Uint8Array[],
  scheduledEventId: number,
  endpointId: string,
  token: string,
): NexusHttpResponse | undefined {
  if (!record) return nexusHttpError(404, 'NOT_FOUND', 'Nexus operation execution was not found');
  const started = nexusOperationStarted(history, scheduledEventId);
  const terminal = history.map(data => ({ data, type: historyEventType(data) })).reverse().find(item => {
    if (![EventType.EVENT_TYPE_NEXUS_OPERATION_COMPLETED, EventType.EVENT_TYPE_NEXUS_OPERATION_FAILED,
      EventType.EVENT_TYPE_NEXUS_OPERATION_CANCELED, EventType.EVENT_TYPE_NEXUS_OPERATION_TIMED_OUT].includes(item.type)) return false;
    const name = item.type === EventType.EVENT_TYPE_NEXUS_OPERATION_COMPLETED ? 'nexusOperationCompletedEventAttributes'
      : item.type === EventType.EVENT_TYPE_NEXUS_OPERATION_FAILED ? 'nexusOperationFailedEventAttributes'
        : item.type === EventType.EVENT_TYPE_NEXUS_OPERATION_CANCELED ? 'nexusOperationCanceledEventAttributes'
          : 'nexusOperationTimedOutEventAttributes';
    return Number(eventAttributes(item.data, name)?.scheduledEventId ?? 0) === scheduledEventId;
  });
  if (!terminal) {
    const linkHeader = nexusHttpLinkHeader(nexusOperationStartedLinks(history, scheduledEventId));
    return started ? {
      statusCode: 201,
      headers: { 'content-type': 'application/json', ...(linkHeader ? { 'nexus-link': linkHeader } : {}) },
      body: Buffer.from(JSON.stringify({ token, state: 'running' })),
    } : undefined;
  }
  const terminalEvent = decodeHistoryEvent(terminal.data);
  if (terminal.type === EventType.EVENT_TYPE_NEXUS_OPERATION_COMPLETED) {
    const payload = terminalEvent.nexusOperationCompletedEventAttributes?.result;
    const { body, contentType, headers } = nexusPayloadHttpContent(payload);
    const linkHeader = nexusHttpLinkHeader(nexusLinksFromLinks(terminalEvent.links));
    return {
      statusCode: 200,
      headers: {
        'nexus-operation-state': 'succeeded',
        ...headers,
        ...(contentType ? { 'content-type': contentType } : {}),
        ...(linkHeader ? { 'nexus-link': linkHeader } : {}),
      },
      body,
    };
  }
  const unsuccessful = terminalEvent.nexusOperationFailedEventAttributes ?? terminalEvent.nexusOperationCanceledEventAttributes ??
    terminalEvent.nexusOperationTimedOutEventAttributes;
  const failure = unsuccessful?.failure;
  const state = terminal.type === EventType.EVENT_TYPE_NEXUS_OPERATION_CANCELED ? 'canceled' : 'failed';
  const handlerNode = nexusHttpFindHandlerFailureNode(failure);
  if (handlerNode) return nexusHttpResponseFromDirectFailure(handlerNode);
  if (terminal.type === EventType.EVENT_TYPE_NEXUS_OPERATION_TIMED_OUT && !started) {
    const type = 'REQUEST_TIMEOUT';
    const statusCode = nexusHttpStatusForHandlerType(type);
    return nexusHttpError(statusCode, type, String(failure?.message ?? 'Nexus request failed'));
  }
  const cause = failure?.cause;
  const causeFailure = cause ? nexusTemporalFailureToJson(cause) : undefined;
  return {
    statusCode: 424,
    headers: { 'content-type': 'application/json', 'nexus-operation-state': state },
    body: Buffer.from(JSON.stringify({
      metadata: { type: 'nexus.OperationError', 'unwrap-error': 'true' },
      message: String(failure?.message ?? `Nexus operation ${state}`),
      ...(failure?.stackTrace ? { stackTrace: failure.stackTrace } : {}),
      ...(causeFailure ? { cause: causeFailure } : {}),
      details: { state },
    })),
  };
}

function nexusHttpFindHandlerFailure(
  failure: NexusFailure | null | undefined,
): NonNullable<NexusFailure['nexusHandlerFailureInfo']> | undefined {
  return nexusHttpFindHandlerFailureNode(failure)?.nexusHandlerFailureInfo ?? undefined;
}

function nexusHttpFindHandlerFailureNode(failure: NexusFailure | null | undefined): NexusFailure | undefined {
  let current = failure;
  for (let depth = 0; current && depth < 16; depth++) {
    if (current.nexusHandlerFailureInfo) return current;
    current = current.cause;
  }
  return undefined;
}

export function nexusHttpStatusForHandlerType(type: string): number {
  switch (type.toUpperCase()) {
    case 'BAD_REQUEST': return 400;
    case 'UNAUTHENTICATED': return 401;
    case 'UNAUTHORIZED': return 403;
    case 'NOT_FOUND': return 404;
    case 'REQUEST_TIMEOUT': return 408;
    case 'CONFLICT': return 409;
    case 'RESOURCE_EXHAUSTED': return 429;
    case 'NOT_IMPLEMENTED': return 501;
    case 'UNAVAILABLE': return 503;
    case 'UPSTREAM_TIMEOUT': return 520;
    default: return 500;
  }
}

/** A value the server stored in the scheduled event's Nexus header map (see `internalNexusHttpCallbackUrlField`). */
export function nexusHttpStoredValue(scheduled: Pick<NexusOperationScheduledAttributes, 'nexusHeader'>, fieldName: string): string {
  return scheduled.nexusHeader?.[fieldName] ?? '';
}

/**
 * The Nexus header map to send to a handler (a worker or an external endpoint): the scheduled event's header map
 * without the fields the server stores there for its own use.
 */
export function nexusWorkerHeader(header: NexusOperationScheduledAttributes['nexusHeader']): { [name: string]: string } {
  const fields = { ...header };
  delete fields[internalNexusHttpCallbackUrlField];
  delete fields[internalNexusHttpCallbackHeadersField];
  delete fields[internalNexusHttpLinksField];
  return fields;
}
