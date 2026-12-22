import assert from 'node:assert/strict';
import test from 'node:test';
import {
  nexusExternalFailureFromJson,
  nexusHttpPayload,
  nexusHttpResponseFromDirectDispatch,
  nexusPayloadHttpContent,
} from '../src/history/nexus/nexus-http.js';
import { nexusOperationFailure } from '../src/history/nexus/nexus-history.js';
import { temporal } from '../src/temporal-proto.js';

test('Nexus HTTP payloads preserve Temporal encodings and metadata', () => {
  const body = Buffer.from('hello');
  const cases = [
    ['application/json', 'json/plain', undefined],
    ['application/octet-stream', 'binary/plain', undefined],
    ['application/json; format=protobuf; message-type="example.Message"', 'json/protobuf', 'example.Message'],
    ['application/x-protobuf; message-type="example.Message"', 'binary/protobuf', 'example.Message'],
    ['text/plain', 'unknown/nexus-content', undefined],
    ['application/json; charset=utf-8', 'unknown/nexus-content', undefined],
    ['', 'unknown/nexus-content', undefined],
  ] as const;
  for (const [contentType, encoding, messageType] of cases) {
    const payload = nexusHttpPayload(body, contentType);
    assert.equal(Buffer.from(payload.metadata?.encoding ?? []).toString(), encoding);
    assert.equal(payload.metadata?.messageType ? Buffer.from(payload.metadata.messageType).toString() : undefined, messageType);
    const http = nexusPayloadHttpContent(payload);
    const restored = nexusHttpPayload(http.body, http.contentType);
    assert.deepEqual(Object.fromEntries(Object.entries(restored.metadata ?? {}).map(([key, value]) => [key, Buffer.from(value)])),
      Object.fromEntries(Object.entries(payload.metadata ?? {}).map(([key, value]) => [key, Buffer.from(value)])));
    assert.deepEqual(Buffer.from(restored.data ?? []), body);
  }
  const empty = nexusHttpPayload(new Uint8Array(), '');
  assert.equal(Buffer.from(empty.metadata?.encoding ?? []).toString(), 'binary/null');
  assert.throws(() => nexusHttpPayload(Uint8Array.of(255), 'application/x-temporal-payload'));
  const custom = { metadata: { encoding: Buffer.from('json/plain'), custom: Buffer.from('value') }, data: body };
  const wrapped = nexusPayloadHttpContent(custom);
  assert.equal(wrapped.contentType, 'application/x-temporal-payload');
  const restored = nexusHttpPayload(wrapped.body, wrapped.contentType);
  assert.deepEqual(temporal.api.common.v1.Payload.encode(restored).finish(), temporal.api.common.v1.Payload.encode(custom).finish());
  const withoutMetadata = nexusPayloadHttpContent({ data: body });
  assert.equal(withoutMetadata.contentType, 'application/x-temporal-payload');
  assert.deepEqual(Buffer.from(nexusHttpPayload(withoutMetadata.body, withoutMetadata.contentType).data ?? []), body);
  const response = nexusHttpResponseFromDirectDispatch({ startOperation: { syncSuccess: {
    payload: { metadata: { encoding: Buffer.from('json/plain') }, data: body },
  } } });
  assert.equal(response.headers['content-type'], 'application/json');
  assert.deepEqual(Buffer.from(response.body), body);
});

test('Nexus operation failures retain the cause under the standard wrapper', () => {
  const cause = { message: 'specific failure', applicationFailureInfo: { type: 'Example' } };
  const failure = nexusOperationFailure({ endpoint: 'endpoint', service: 'service', operation: 'operation' }, 7, cause);
  assert.equal(failure.message, 'nexus operation completed unsuccessfully');
  assert.deepEqual(failure.cause, cause);
  assert.equal(failure.nexusOperationExecutionFailureInfo?.scheduledEventId, 7);
});

test('direct Nexus operation failures retain their state and Temporal cause', () => {
  for (const [state, info] of [
    ['failed', { applicationFailureInfo: { type: 'InsufficientFunds', nonRetryable: true } }],
    ['canceled', { canceledFailureInfo: {} }],
  ] as const) {
    const failure = { message: 'operation stopped', stackTrace: 'worker stack', ...info,
      cause: { message: 'underlying cause', applicationFailureInfo: { type: 'Details' } } };
    const response = nexusHttpResponseFromDirectDispatch({ startOperation: { failure } });
    assert.equal(response.statusCode, 424);
    assert.equal(response.headers['nexus-operation-state'], state);
    const body = JSON.parse(Buffer.from(response.body).toString('utf8'));
    assert.equal(body.metadata['unwrap-error'], 'true');
    assert.equal(body.details.state, state);
    const restored = nexusExternalFailureFromJson(body);
    assert.equal(restored.message, failure.message);
    assert.equal(restored.stackTrace, failure.stackTrace);
    assert.equal(restored.applicationFailureInfo?.type, state === 'failed' ? 'InsufficientFunds' : undefined);
    assert.equal(restored.applicationFailureInfo?.nonRetryable, state === 'failed' ? true : undefined);
    assert.equal(Boolean(restored.canceledFailureInfo), state === 'canceled');
    assert.equal(restored.cause?.message, 'underlying cause');
    assert.equal(restored.cause?.applicationFailureInfo?.type, 'Details');
  }
});

test('direct Nexus task failures remain handler errors', () => {
  const response = nexusHttpResponseFromDirectDispatch(undefined, {
    message: 'invalid request', nexusHandlerFailureInfo: { type: 'BAD_REQUEST' },
  });
  assert.equal(response.statusCode, 400);
  const body = JSON.parse(Buffer.from(response.body).toString('utf8'));
  assert.equal(body.metadata.type, 'nexus.HandlerError');
  assert.equal(body.details.type, 'BAD_REQUEST');
});

test('Nexus handler errors retain retry behavior, encoded attributes, and causes', () => {
  const failure = temporal.api.failure.v1.Failure.fromObject({
    message: 'invalid request', stackTrace: 'handler stack',
    encodedAttributes: { metadata: { encoding: Buffer.from('json/plain') }, data: Buffer.from('"private"') },
    nexusHandlerFailureInfo: { type: 'BAD_REQUEST', retryBehavior: 2 },
    cause: { message: 'bad input', applicationFailureInfo: { type: 'InvalidInput' } },
  });
  const response = nexusHttpResponseFromDirectDispatch(undefined, failure);
  const body = JSON.parse(Buffer.from(response.body).toString('utf8'));
  assert.equal(response.statusCode, 400);
  assert.equal(body.stackTrace, 'handler stack');
  assert.equal(body.details.retryableOverride, false);
  assert.equal(body.cause.details.applicationFailureInfo.type, 'InvalidInput');
  const restored = nexusExternalFailureFromJson(body);
  assert.equal(restored.nexusHandlerFailureInfo?.retryBehavior, 2);
  assert.deepEqual(Buffer.from(restored.encodedAttributes?.data ?? []), Buffer.from('"private"'));
  assert.equal(restored.cause?.applicationFailureInfo?.type, 'InvalidInput');
});

test('Temporal failure JSON uses protobuf duration strings for retry delays', () => {
  for (const [seconds, nanos, expected] of [
    [1, 250_000_000, '1.250s'], [0, 123_456_000, '0.123456s'], [0, 123, '0.000000123s'],
  ] as const) {
    const response = nexusHttpResponseFromDirectDispatch({ startOperation: { failure: temporal.api.failure.v1.Failure.fromObject({
      message: 'retry later', applicationFailureInfo: { type: 'Busy', nextRetryDelay: { seconds, nanos } },
    }) } });
    const body = JSON.parse(Buffer.from(response.body).toString('utf8'));
    assert.equal(body.cause.details.applicationFailureInfo.nextRetryDelay, expected);
    const restored = nexusExternalFailureFromJson(body);
    assert.equal(Number(restored.applicationFailureInfo?.nextRetryDelay?.seconds ?? 0), seconds);
    assert.equal(restored.applicationFailureInfo?.nextRetryDelay?.nanos, nanos);
  }
});
