import assert from 'node:assert/strict';
import test from 'node:test';
import {
  nexusExternalFailureFromJson,
  nexusHttpContentHeaders,
  nexusHttpLinkHeader,
  nexusHttpPayload,
  nexusHttpResponseFromDirectDispatch,
  nexusPayloadHttpContent,
} from '../src/history/nexus/nexus-http.js';
import { parseNexusMediaType } from '../src/history/nexus/nexus-media-type.js';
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

test('Nexus HTTP content headers round-trip with unrecognized payloads', () => {
  const headers = nexusHttpContentHeaders(new Headers({
    'Content-Type': 'application/json', 'Content-Language': 'de', 'Content-Length': '5',
    'Content-Encoding': 'identity', 'X-Trace': 'trace',
  }));
  assert.deepEqual(headers, { language: 'de' });
  const body = Buffer.from('hello');
  const payload = nexusHttpPayload(body, 'application/json', headers);
  assert.equal(Buffer.from(payload.metadata?.encoding ?? []).toString(), 'unknown/nexus-content');
  const http = nexusPayloadHttpContent(payload);
  assert.equal(http.contentType, 'application/json');
  assert.deepEqual(http.headers, { 'content-language': 'de' });
  const restored = nexusHttpPayload(http.body, http.contentType, nexusHttpContentHeaders(http.headers ?? {}));
  assert.deepEqual(temporal.api.common.v1.Payload.encode(restored).finish(), temporal.api.common.v1.Payload.encode(payload).finish());
  const response = nexusHttpResponseFromDirectDispatch({ startOperation: { syncSuccess: { payload } } });
  assert.equal(response.headers['content-language'], 'de');
  assert.equal(response.headers['content-type'], 'application/json');
  const unsafe = nexusPayloadHttpContent({
    metadata: { encoding: Buffer.from('unknown/nexus-content'), language: Buffer.from('de\nInjected: value') }, data: body,
  });
  assert.equal(unsafe.contentType, 'application/x-temporal-payload');
  const unsafeType = nexusPayloadHttpContent({
    metadata: { encoding: Buffer.from('unknown/nexus-content'), type: Buffer.from('text/plain\nInjected: value') }, data: body,
  });
  assert.equal(unsafeType.contentType, 'application/x-temporal-payload');
});

test('Nexus HTTP media types follow MIME parameter syntax', () => {
  const cases = [
    ['application/json;', 'json/plain', undefined],
    ['application/json; charset', 'unknown/nexus-content', undefined],
    ['application/json; charset=', 'unknown/nexus-content', undefined],
    ['application/json; format=protobuf; message-type=Foo; message-type=Bar', 'unknown/nexus-content', undefined],
    ['application/json; format=protobuf; message-type=Foo; message-type=Foo', 'json/protobuf', 'Foo'],
    ["application/json; format=protobuf; message-type*=UTF-8''Foo%2EBar", 'json/protobuf', 'Foo.Bar'],
    ["application/x-protobuf; message-type*0*=UTF-8''Foo%2E; message-type*1*=Bar", 'binary/protobuf', 'Foo.Bar'],
    ['application/json; format=protobuf; message-type="Foo\\"Bar"', 'json/protobuf', 'Foo"Bar'],
    ['application/x-temporal-payload; invalid', 'unknown/nexus-content', undefined],
  ] as const;
  for (const [contentType, encoding, messageType] of cases) {
    const payload = nexusHttpPayload(Buffer.from('body'), contentType);
    assert.equal(Buffer.from(payload.metadata?.encoding ?? []).toString(), encoding, contentType);
    assert.equal(payload.metadata?.messageType ? Buffer.from(payload.metadata.messageType).toString() : undefined, messageType, contentType);
  }
  const bytes = nexusHttpPayload(Buffer.from('body'), "application/x-protobuf; message-type*=UTF-8''Foo%FF");
  assert.deepEqual(Buffer.from(bytes.metadata?.messageType ?? []), Buffer.from([0x46, 0x6f, 0x6f, 0xff]));
});

test('Nexus HTTP headers retain their original bytes', () => {
  const disposition = 'attachment; filename="café.txt"';
  const payload = nexusHttpPayload(Buffer.from('body'), 'application/json', { disposition });
  assert.deepEqual(Buffer.from(payload.metadata?.disposition ?? []), Buffer.from(disposition, 'latin1'));
  assert.equal(nexusPayloadHttpContent(payload).headers?.['content-disposition'], disposition);
  const protobuf = nexusHttpPayload(Buffer.from('body'), 'application/x-protobuf; message-type="café"');
  assert.deepEqual(Buffer.from(protobuf.metadata?.messageType ?? []), Buffer.from('café', 'latin1'));
  const http = nexusPayloadHttpContent(protobuf);
  assert.deepEqual(Buffer.from(nexusHttpPayload(http.body, http.contentType).metadata?.messageType ?? []), Buffer.from('café', 'latin1'));
  const unsafe = nexusPayloadHttpContent({
    metadata: { encoding: Buffer.from('unknown/nexus-content'), type: Buffer.from('text/plain\r\nInjected: value') },
  });
  assert.equal(unsafe.contentType, 'application/x-temporal-payload');
});

test('payload metadata cannot set reserved Nexus content headers in any letter case', () => {
  const data = Buffer.from('OKHTTP/1.1 200 OK');
  for (const name of ['length', 'Length', 'LENGTH', 'Encoding', 'Type']) {
    const payload = { metadata: {
      encoding: Buffer.from('unknown/nexus-content'), type: Buffer.from('text/plain'), [name]: Buffer.from('2'),
    }, data };
    const { headers } = nexusHttpResponseFromDirectDispatch({ startOperation: { syncSuccess: { payload } } });
    assert.deepEqual(headers, {
      'nexus-operation-state': 'succeeded', 'content-type': 'application/x-temporal-payload',
    }, name);
  }
  const mixedCase = nexusPayloadHttpContent({
    metadata: { encoding: Buffer.from('unknown/nexus-content'), Language: Buffer.from('de') }, data,
  });
  assert.deepEqual(mixedCase.headers, { 'content-language': 'de' });
  const repeated = nexusPayloadHttpContent({ metadata: {
    encoding: Buffer.from('unknown/nexus-content'), Language: Buffer.from('de'), language: Buffer.from('fr'),
  }, data });
  assert.equal(repeated.contentType, 'application/x-temporal-payload');
});

test('worker values with control characters never reach a Nexus response header', () => {
  const controls = [...Array.from({ length: 32 }, (_, code) => code), 127].filter(code => code !== 9);
  for (const code of controls) {
    const value = `a${String.fromCharCode(code)}b`;
    const bytes = Buffer.from(value, 'latin1');
    for (const metadata of [
      { encoding: Buffer.from('unknown/nexus-content'), type: bytes },
      { encoding: Buffer.from('unknown/nexus-content'), language: bytes },
      { encoding: Buffer.from('json/protobuf'), messageType: bytes },
      { encoding: Buffer.from('json/plain'), 'content-type': bytes },
    ]) {
      const content = nexusPayloadHttpContent({ metadata });
      assert.equal(content.contentType, 'application/x-temporal-payload', `${code} in ${Object.keys(metadata).join()}`);
      assert.equal(content.headers, undefined);
    }
    assert.equal(nexusHttpLinkHeader([{ url: `https://example.com/${value}`, type: 'type' }]), undefined, `link URL ${code}`);
    assert.equal(nexusHttpLinkHeader([{ url: 'https://example.com/', type: value }]), undefined, `link type ${code}`);
    const invalidState = nexusHttpResponseFromDirectDispatch({ startOperation: { operationError: { operationState: value } } });
    assert.equal(invalidState.statusCode, 500, `operation state ${code}`);
    assert.equal(invalidState.headers['nexus-operation-state'], undefined);
  }
  assert.equal(nexusHttpLinkHeader([{ url: 'https://example.com/\u20ac', type: 'type' }]), undefined);
});

test('a content header named like an object prototype field stays payload metadata', () => {
  const headers = nexusHttpContentHeaders(new Headers([['content-__proto__', 'first'], ['content-buffer', 'second']]));
  const payload = nexusHttpPayload(Buffer.from('body'), 'text/plain', headers);
  assert.deepEqual(Object.entries(payload.metadata ?? {}).map(([name, value]) => [name, Buffer.from(value).toString()]).sort(), [
    ['__proto__', 'first'], ['buffer', 'second'], ['encoding', 'unknown/nexus-content'], ['type', 'text/plain'],
  ]);
});

test('Nexus media types use Go\'s white space and accept a type without a subtype', () => {
  // Header values hold UTF-8 bytes as Latin-1 characters: a lone 0xA0 is not white space, 0xC2 0xA0 is U+00A0.
  assert.equal(parseNexusMediaType('application/json\u00a0'), undefined);
  assert.equal(parseNexusMediaType('application/json;\u00a0charset=utf-8'), undefined);
  for (const space of ['\u00c2\u00a0', '\u00c2\u0085', '\u00e2\u0080\u0083', '\u00e3\u0080\u0080', '\t', ' ']) {
    const parsed = parseNexusMediaType(`${space}Application/JSON${space};${space}charset${space}=${space}utf-8${space};${space}`);
    assert.equal(parsed?.essence, 'application/json', JSON.stringify(space));
    assert.equal(parsed.parameters.get('charset')?.toString(), 'utf-8');
  }
  assert.equal(parseNexusMediaType('token')?.essence, 'token');
  assert.equal(parseNexusMediaType('token/'), undefined);
  assert.equal(Buffer.from(nexusHttpPayload(Buffer.from('1'), 'application/json\u00a0').metadata?.encoding ?? []).toString(),
    'unknown/nexus-content');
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
