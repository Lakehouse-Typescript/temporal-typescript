import { Metadata, status, type ServerUnaryCall, type UntypedServiceImplementation } from '@grpc/grpc-js';
import { EventEmitter } from 'node:events';
import type { IncomingMessage, ServerResponse } from 'node:http';
import { isIP } from 'node:net';
import { temporalProtoRoot } from '../temporal-proto.js';
import { MAX_NODE_TIMER_DELAY_MS } from '../timers.js';
import { RpcError, asServiceError, reportUnexpectedError } from './grpc.js';
import { connectionNominatedHeaderNames, isHopByHopHeader } from './http-headers.js';
import { isInternalOnlyMetadataKey } from './ingress-metadata.js';
import { isRawJsonNumber, parseJsonKeepingNumbers, plainJsonNumber } from './json-numbers.js';
import type { PrometheusRpcMetrics } from './metrics.js';
import { closeHttpRequestAfterResponse, drainOrCloseRejectedHttpRequest } from './http-request-lifecycle.js';
import { ConcurrencyLimiter } from './concurrency-limiter.js';
import {
  InboundBodyBudget,
  type InboundBodyBudgetLease,
  inboundBodyReservationBytes,
} from './inbound-body-budget.js';

interface ProtoEnumReflection {
  values: Record<string, number>;
}

interface ProtoFieldReflection {
  name: string;
  jsonName?: string;
  protoName?: string;
  type: string;
  rule?: string;
  keyType?: string;
  resolvedType?: ProtoMessageReflection | ProtoEnumReflection;
}

interface ProtoMessageReflection {
  fullName: string;
  fields: Record<string, ProtoFieldReflection>;
  encode?(value: unknown): { finish(): Uint8Array };
  decode?(value: Uint8Array): unknown;
}

interface ProtoMethodReflection {
  name: string;
  parsedOptions?: Array<Record<string, unknown>>;
  resolvedRequestType: ProtoMessageReflection;
  resolvedResponseType: ProtoMessageReflection;
}

interface ProtoServiceReflection {
  fullName: string;
  methods: Record<string, ProtoMethodReflection>;
}

interface HttpBinding {
  verb: string;
  template: string;
  body?: string;
}

interface CompiledRoute {
  verb: string;
  template: string;
  expression: RegExp;
  captures: string[];
  body?: string;
  apiName: string;
  method: ProtoMethodReflection;
  handler: (call: ServerUnaryCall<Record<string, unknown>, unknown>, callback: (error: unknown, response?: unknown) => void) => void;
}

export interface HttpGatewayService {
  reflection: ProtoServiceReflection;
  serviceDefinition: Record<string, unknown>;
  handlers: UntypedServiceImplementation;
}

export interface HttpGatewayOptions {
  maxRequestBytes: number;
  /** Maximum number of HTTP API requests that may be processed concurrently. */
  maxConcurrentRequests?: number;
  concurrencyLimiter?: ConcurrencyLimiter;
  bodyBudget?: InboundBodyBudget;
  requestTimeoutMs: number;
  metrics?: PrometheusRpcMetrics;
  authorizationEnabled?: boolean;
  requireTlsForRemoteClients?: boolean;
  trustProxyTls?: boolean;
  trustedProxyCidrs?: string[];
  /**
   * Whether loopback peers count as local clients exempt from the remote-client authorization and HTTPS rules.
   * Defaults to true only when neither a trusted proxy nor authorization is configured, because a same-host
   * proxy makes every request arrive from loopback.
   */
  trustLoopback?: boolean;
}

const googleHttpRuleName = '(google.api.http)';
const supportedVerbs = ['get', 'put', 'post', 'delete', 'patch'] as const;

/** Decodes base64 as protobuf JSON reads it: the standard or the URL-safe alphabet, with or without padding. */
function decodeBase64(value: unknown): Buffer | undefined {
  if (typeof value !== 'string' || !/^(?:[A-Za-z0-9+/]*|[A-Za-z0-9_-]*)={0,2}$/.test(value)) return undefined;
  const digits = value.replace(/=+$/, '').length;
  if (digits % 4 === 1 || digits < value.length && value.length % 4 !== 0) return undefined;
  return Buffer.from(value, 'base64');
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === 'object' && !Array.isArray(value) && !(value instanceof Uint8Array) &&
    !isRawJsonNumber(value);
}

const maxHttpJsonNestingDepth = 256;

function assertHttpJsonNestingDepth(value: unknown, depth = 0): void {
  if (depth > maxHttpJsonNestingDepth) {
    throw new RpcError(status.INVALID_ARGUMENT,
      `HTTP API JSON supports a maximum nesting depth of ${maxHttpJsonNestingDepth}`);
  }
  if (Array.isArray(value)) {
    for (const item of value) assertHttpJsonNestingDepth(item, depth + 1);
    return;
  }
  if (isRecord(value)) {
    for (const key in value) {
      if (Object.prototype.hasOwnProperty.call(value, key)) assertHttpJsonNestingDepth(value[key], depth + 1);
    }
  }
}

function camelCase(value: string): string {
  return value.replace(/_([a-z0-9])/gi, (_match, letter: string) => letter.toUpperCase());
}

function snakeCase(value: string): string {
  return value.replace(/[A-Z]/g, letter => `_${letter.toLowerCase()}`);
}

function fieldsOf(message: ProtoMessageReflection): ProtoFieldReflection[] {
  return Object.values(message.fields ?? {});
}

function findField(message: ProtoMessageReflection, key: string): ProtoFieldReflection | undefined {
  const normalized = camelCase(key);
  return fieldsOf(message).find(field =>
    field.name === normalized || field.jsonName === normalized ||
    field.protoName === key || field.protoName === snakeCase(normalized),
  );
}

function isEnum(value: ProtoMessageReflection | ProtoEnumReflection | undefined): value is ProtoEnumReflection {
  return Boolean(value && 'values' in value && !('fields' in value));
}

function normalizeIntegerText(value: string): string {
  const negative = value.startsWith('-');
  const digits = value.slice(negative ? 1 : 0).replace(/^0+/, '') || '0';
  return negative && digits !== '0' ? `-${digits}` : digits;
}

function enumNumber(field: ProtoFieldReflection, json: unknown): number {
  const value = plainJsonNumber(json);
  const enumType = isEnum(field.resolvedType) ? field.resolvedType : undefined;
  let numericValue: number;
  if (typeof value === 'number' && Number.isInteger(value)) {
    numericValue = value;
  } else if (typeof value === 'string') {
    const name = value.split('.').at(-1)!;
    if (enumType && Object.prototype.hasOwnProperty.call(enumType.values, name)) {
      return enumType.values[name]!;
    }
    if (!/^-?\d+$/.test(value)) throw new RpcError(status.INVALID_ARGUMENT, `${field.name} must be a valid enum value`);
    const integerText = normalizeIntegerText(value);
    if (integerText.replace(/^-/, '').length > 10) {
      throw new RpcError(status.INVALID_ARGUMENT, `${field.name} must be a valid enum value`);
    }
    numericValue = Number(integerText);
  } else {
    throw new RpcError(status.INVALID_ARGUMENT, `${field.name} must be a valid enum value`);
  }
  if (!Number.isSafeInteger(numericValue) || numericValue < -2_147_483_648 || numericValue > 2_147_483_647) {
    throw new RpcError(status.INVALID_ARGUMENT, `${field.name} must be a valid enum value`);
  }
  return numericValue;
}

function integerJsonValue(type: string, json: unknown, field: string): number | string {
  const value = plainJsonNumber(json);
  if (typeof value !== 'number' && typeof value !== 'string') {
    throw new RpcError(status.INVALID_ARGUMENT, `${field} must be an integer`);
  }
  if (typeof value === 'number' && !Number.isSafeInteger(value)) {
    throw new RpcError(status.INVALID_ARGUMENT, `${field} must be an exactly represented integer`);
  }
  const text = String(value);
  if (!/^-?\d+$/.test(text)) throw new RpcError(status.INVALID_ARGUMENT, `${field} must be an integer`);
  const unsigned = type === 'uint32' || type === 'fixed32' || type === 'uint64' || type === 'fixed64';
  const wide = type === 'int64' || type === 'uint64' || type === 'sint64' || type === 'fixed64' || type === 'sfixed64';
  const integerText = normalizeIntegerText(text);
  if (integerText.replace(/^-/, '').length > (wide ? 20 : 10)) {
    throw new RpcError(status.INVALID_ARGUMENT, `${field} is outside the ${type} range`);
  }
  const integer = BigInt(integerText);
  const bits = wide ? 64n : 32n;
  const minimum = unsigned ? 0n : -(1n << (bits - 1n));
  const maximum = unsigned ? (1n << bits) - 1n : (1n << (bits - 1n)) - 1n;
  if (integer < minimum || integer > maximum) {
    throw new RpcError(status.INVALID_ARGUMENT, `${field} is outside the ${type} range`);
  }
  return wide ? integer.toString() : Number(integer);
}

function integerJsonComponent(json: unknown): number | undefined {
  const value = plainJsonNumber(json);
  if (typeof value === 'number') return Number.isSafeInteger(value) ? value : undefined;
  if (typeof value !== 'string' || !/^-?\d+$/.test(value)) return undefined;
  const integer = Number(value);
  return Number.isSafeInteger(integer) ? integer : undefined;
}

function floatingJsonValue(json: unknown, field: string): number {
  const value = plainJsonNumber(json);
  if (value === 'NaN') return Number.NaN;
  if (value === 'Infinity') return Number.POSITIVE_INFINITY;
  if (value === '-Infinity') return Number.NEGATIVE_INFINITY;
  if (typeof value !== 'number' && typeof value !== 'string') {
    throw new RpcError(status.INVALID_ARGUMENT, `${field} must be numeric`);
  }
  if (value === '') throw new RpcError(status.INVALID_ARGUMENT, `${field} must be numeric`);
  const number = Number(value);
  if (!Number.isFinite(number)) throw new RpcError(status.INVALID_ARGUMENT, `${field} must be numeric`);
  return number;
}

function floatingJsonOutput(value: unknown): unknown {
  if (typeof value !== 'number') return value;
  if (Number.isNaN(value)) return 'NaN';
  if (value === Number.POSITIVE_INFINITY) return 'Infinity';
  if (value === Number.NEGATIVE_INFINITY) return '-Infinity';
  return value;
}

function timestampFromJson(value: unknown): Record<string, number> {
  if (!isRecord(value) || typeof value.seconds !== 'string' && typeof plainJsonNumber(value.seconds) !== 'number') {
    if (typeof value !== 'string') throw new RpcError(status.INVALID_ARGUMENT, 'Timestamp must be an RFC 3339 string');
    const match = /^(\d{4})-(\d\d)-(\d\d)T(\d\d):(\d\d):(\d\d)(?:\.(\d{1,9}))?(Z|[+-]\d\d:\d\d)$/.exec(value);
    if (!match) throw new RpcError(status.INVALID_ARGUMENT, 'Timestamp must be an RFC 3339 string');
    const year = Number(match[1]);
    const month = Number(match[2]);
    const day = Number(match[3]);
    const hour = Number(match[4]);
    const minute = Number(match[5]);
    const second = Number(match[6]);
    const zone = match[8]!;
    const offset = /^([+-])(\d\d):(\d\d)$/.exec(zone);
    const endOfMonth = new Date(0);
    endOfMonth.setUTCFullYear(year, month, 0);
    if (year < 1 || month < 1 || month > 12 || day < 1 || day > endOfMonth.getUTCDate() ||
      hour > 23 || minute > 59 || second > 59 || offset && (Number(offset[2]) > 23 || Number(offset[3]) > 59)) {
      throw new RpcError(status.INVALID_ARGUMENT, 'Timestamp is outside the supported range');
    }
    const milliseconds = Date.parse(`${match[1]}-${match[2]}-${match[3]}T${match[4]}:${match[5]}:${match[6]}${zone}`);
    if (!Number.isFinite(milliseconds)) throw new RpcError(status.INVALID_ARGUMENT, 'Timestamp is outside the supported range');
    const seconds = Math.floor(milliseconds / 1000);
    const nanos = Number((match[7] ?? '').padEnd(9, '0'));
    if (seconds < -62_135_596_800 || seconds > 253_402_300_799) {
      throw new RpcError(status.INVALID_ARGUMENT, 'Timestamp is outside the supported range');
    }
    return { seconds, nanos };
  }
  const seconds = integerJsonComponent(value.seconds);
  const nanos = integerJsonComponent(value.nanos ?? 0);
  if (seconds === undefined || nanos === undefined || seconds < -62_135_596_800 || seconds > 253_402_300_799 ||
    !Number.isInteger(nanos) || nanos < 0 || nanos >= 1_000_000_000) {
    throw new RpcError(status.INVALID_ARGUMENT, 'Timestamp is outside the supported range');
  }
  return { seconds, nanos };
}

function durationFromJson(value: unknown): Record<string, number> {
  if (isRecord(value)) {
    const seconds = integerJsonComponent(value.seconds ?? 0);
    const nanos = integerJsonComponent(value.nanos ?? 0);
    if (seconds === undefined || nanos === undefined || Math.abs(seconds) > 315_576_000_000 ||
      !Number.isInteger(nanos) || Math.abs(nanos) >= 1_000_000_000 ||
      seconds > 0 && nanos < 0 || seconds < 0 && nanos > 0) {
      throw new RpcError(status.INVALID_ARGUMENT, 'Duration is outside the supported range');
    }
    return { seconds, nanos };
  }
  if (typeof value !== 'string') throw new RpcError(status.INVALID_ARGUMENT, 'Duration must be a protobuf duration string');
  const match = /^(-)?(\d+)(?:\.(\d{1,9}))?s$/.exec(value);
  if (!match) throw new RpcError(status.INVALID_ARGUMENT, 'Duration must be a protobuf duration string');
  const sign = match[1] ? -1 : 1;
  const seconds = Number(match[2]) * sign;
  const nanos = Number((match[3] ?? '').padEnd(9, '0')) * sign;
  if (!Number.isSafeInteger(seconds) || seconds > 315_576_000_000 || seconds < -315_576_000_000) {
    throw new RpcError(status.INVALID_ARGUMENT, 'Duration is outside the supported range');
  }
  return { seconds, nanos };
}

function isWellKnown(type: ProtoMessageReflection, name: string): boolean {
  return type.fullName.replace(/^\./, '') === `google.protobuf.${name}`;
}

function withoutCollection(field: ProtoFieldReflection): ProtoFieldReflection {
  const { rule: _rule, keyType: _keyType, ...element } = field;
  return element;
}

function anyUsesSpecialJson(type: ProtoMessageReflection): boolean {
  const name = type.fullName.replace(/^\./, '');
  return new Set([
    'google.protobuf.Any', 'google.protobuf.BoolValue', 'google.protobuf.BytesValue',
    'google.protobuf.DoubleValue', 'google.protobuf.Duration', 'google.protobuf.FieldMask',
    'google.protobuf.FloatValue', 'google.protobuf.Int32Value', 'google.protobuf.Int64Value',
    'google.protobuf.ListValue', 'google.protobuf.StringValue', 'google.protobuf.Struct',
    'google.protobuf.Timestamp', 'google.protobuf.UInt32Value', 'google.protobuf.UInt64Value',
    'google.protobuf.Value',
  ]).has(name);
}

function fromWellKnownJson(type: ProtoMessageReflection, value: unknown): unknown {
  if (isWellKnown(type, 'Timestamp')) return timestampFromJson(value);
  if (isWellKnown(type, 'Duration')) return durationFromJson(value);
  if (isWellKnown(type, 'Empty')) return {};
  if (isWellKnown(type, 'FieldMask')) {
    if (typeof value !== 'string') throw new RpcError(status.INVALID_ARGUMENT, 'FieldMask must be a comma-separated string');
    return { paths: value ? value.split(',').map(path => path.replace(/[A-Z]/g, letter => `_${letter.toLowerCase()}`)) : [] };
  }
  if (isWellKnown(type, 'Struct')) {
    if (!isRecord(value)) throw new RpcError(status.INVALID_ARGUMENT, 'Struct must be a JSON object');
    return { fields: Object.fromEntries(Object.entries(value).map(([key, item]) => [key, valueFromJson(item)])) };
  }
  if (isWellKnown(type, 'ListValue')) {
    if (!Array.isArray(value)) throw new RpcError(status.INVALID_ARGUMENT, 'ListValue must be a JSON array');
    return { values: value.map(valueFromJson) };
  }
  if (isWellKnown(type, 'Value')) return valueFromJson(value);
  const wrapper = /google\.protobuf\.(Double|Float|Int64|UInt64|Int32|UInt32|Bool|String|Bytes)Value$/.test(type.fullName);
  if (wrapper) {
    if (type.fullName.endsWith('.BytesValue')) {
      const bytes = decodeBase64(value);
      if (!bytes) throw new RpcError(status.INVALID_ARGUMENT, 'BytesValue must be base64 encoded');
      return { value: bytes };
    }
    if (type.fullName.endsWith('.BoolValue')) {
      if (value !== true && value !== false && value !== 'true' && value !== 'false') {
        throw new RpcError(status.INVALID_ARGUMENT, 'BoolValue must be boolean');
      }
      return { value: value === true || value === 'true' };
    }
    const wrapperType = type.fullName.split('.').at(-1);
    if (wrapperType === 'Int64Value') return { value: integerJsonValue('int64', value, wrapperType) };
    if (wrapperType === 'UInt64Value') return { value: integerJsonValue('uint64', value, wrapperType) };
    if (wrapperType === 'Int32Value') return { value: integerJsonValue('int32', value, wrapperType) };
    if (wrapperType === 'UInt32Value') return { value: integerJsonValue('uint32', value, wrapperType) };
    if (wrapperType === 'DoubleValue' || wrapperType === 'FloatValue') {
      return { value: floatingJsonValue(value, wrapperType) };
    }
    if (typeof value !== 'string') throw new RpcError(status.INVALID_ARGUMENT, 'StringValue must be a string');
    return { value };
  }
  if (isWellKnown(type, 'Any')) {
    if (!isRecord(value) || typeof value['@type'] !== 'string') {
      throw new RpcError(status.INVALID_ARGUMENT, 'Any values must include an @type property');
    }
    const typeUrl = value['@type'];
    const typeName = typeUrl.split('/').at(-1)!;
    let embedded: ProtoMessageReflection;
    try {
      embedded = (temporalProtoRoot as unknown as { lookupType(name: string): ProtoMessageReflection }).lookupType(typeName);
    } catch {
      throw new RpcError(status.INVALID_ARGUMENT, `Any type ${typeName} is unknown`);
    }
    let message: unknown;
    if (anyUsesSpecialJson(embedded)) {
      if (!Object.prototype.hasOwnProperty.call(value, 'value')) {
        throw new RpcError(status.INVALID_ARGUMENT, `Any type ${typeName} must include a value property`);
      }
      message = fromWellKnownJson(embedded, value.value);
      if (message === undefined) throw new RpcError(status.INVALID_ARGUMENT, `Any type ${typeName} has an invalid value`);
    } else {
      const payload = { ...value };
      delete payload['@type'];
      message = fromProtoJson(embedded, payload);
    }
    const bytes = embedded.encode?.(message).finish();
    if (!bytes) throw new RpcError(status.INVALID_ARGUMENT, `Any type ${typeName} cannot be encoded`);
    return { typeUrl, value: bytes };
  }
  return undefined;
}

function valueFromJson(json: unknown): Record<string, unknown> {
  const value = plainJsonNumber(json);
  if (value === null) return { nullValue: 0 };
  if (typeof value === 'boolean') return { boolValue: value };
  if (typeof value === 'number') return { numberValue: value };
  if (typeof value === 'string') return { stringValue: value };
  if (Array.isArray(value)) return { listValue: { values: value.map(valueFromJson) } };
  if (isRecord(value)) {
    return { structValue: { fields: Object.fromEntries(Object.entries(value).map(([key, item]) => [key, valueFromJson(item)])) } };
  }
  throw new RpcError(status.INVALID_ARGUMENT, 'Value must be a JSON value');
}

function temporalPayloadType(type: ProtoMessageReflection): 'payload' | 'payloads' | undefined {
  const name = type.fullName.replace(/^\./, '');
  if (name === 'temporal.api.common.v1.Payload') return 'payload';
  if (name === 'temporal.api.common.v1.Payloads') return 'payloads';
  return undefined;
}

function decodePayloadBase64(value: unknown): Buffer | undefined {
  if (typeof value !== 'string' || !/^[A-Za-z0-9+/_-]*={0,2}$/.test(value) || value.length % 4 === 1) return undefined;
  const bytes = Buffer.from(value, 'base64');
  if (bytes.toString('base64').replace(/=+$/, '') !== value.replace(/-/g, '+').replace(/_/g, '/').replace(/=+$/, '')) {
    return undefined;
  }
  return bytes;
}

function payloadFromJson(value: unknown): Record<string, unknown> {
  if (value === null) return { metadata: { encoding: Buffer.from('binary/null') } };
  if (isRecord(value) && isRecord(value.metadata) && typeof value.metadata.encoding === 'string') {
    const keys = Object.keys(value);
    const metadata = Object.entries(value.metadata).map(([key, item]) => [key, decodePayloadBase64(item)] as const);
    const data = decodePayloadBase64(value.data);
    const binaryNull = decodePayloadBase64(value.metadata.encoding)?.toString('utf8') === 'binary/null';
    if (metadata.every(([, bytes]) => bytes !== undefined) &&
      ((keys.length === 2 && keys.includes('data') && data !== undefined) ||
       (keys.length === 1 && binaryNull))) {
      return { metadata: Object.fromEntries(metadata), ...(data ? { data } : {}) };
    }
  }
  if (isRecord(value) && Object.hasOwn(value, '_protoMessageType')) {
    if (typeof value._protoMessageType !== 'string') {
      throw new RpcError(status.INVALID_ARGUMENT, '_protoMessageType must be a string');
    }
    const { _protoMessageType: messageType, ...data } = value;
    return {
      metadata: { encoding: Buffer.from('json/protobuf'), messageType: Buffer.from(messageType) },
      data: Buffer.from(JSON.stringify(data)),
    };
  }
  return { metadata: { encoding: Buffer.from('json/plain') }, data: Buffer.from(JSON.stringify(value)) };
}

function fromFieldJson(field: ProtoFieldReflection, value: unknown, payloadShorthand = true): unknown {
  if (field.rule === 'repeated') {
    if (!Array.isArray(value)) throw new RpcError(status.INVALID_ARGUMENT, `${field.name} must be an array`);
    return value.map(item => fromFieldJson(withoutCollection(field), item, payloadShorthand));
  }
  if (field.keyType) {
    if (!isRecord(value)) throw new RpcError(status.INVALID_ARGUMENT, `${field.name} must be a JSON object`);
    return Object.fromEntries(Object.entries(value).map(([key, item]) => [
      key,
      fromFieldJson(withoutCollection(field), item, payloadShorthand),
    ]));
  }
  if (isEnum(field.resolvedType)) return enumNumber(field, value);
  if (field.type === 'bytes') {
    if (value instanceof Uint8Array) return value;
    const bytes = decodeBase64(value);
    if (!bytes) throw new RpcError(status.INVALID_ARGUMENT, `${field.name} must be base64 encoded`);
    return bytes;
  }
  if (field.resolvedType && 'fields' in field.resolvedType) {
    const payloadType = temporalPayloadType(field.resolvedType);
    if (payloadShorthand && payloadType === 'payload') return payloadFromJson(value);
    if (payloadShorthand && payloadType === 'payloads' && (Array.isArray(value) || value === null)) {
      return { payloads: (value ?? []).map(payloadFromJson) };
    }
    const special = fromWellKnownJson(field.resolvedType, value);
    if (special !== undefined) return special;
    if (!isRecord(value)) throw new RpcError(status.INVALID_ARGUMENT, `${field.name} must be a JSON object`);
    return fromProtoJson(field.resolvedType, value, payloadShorthand);
  }
  if (['int32', 'uint32', 'sint32', 'fixed32', 'sfixed32', 'float', 'double'].includes(field.type)) {
    if (field.type === 'float' || field.type === 'double') return floatingJsonValue(value, field.name);
    return integerJsonValue(field.type, value, field.name);
  }
  if (['int64', 'uint64', 'sint64', 'fixed64', 'sfixed64'].includes(field.type)) {
    return integerJsonValue(field.type, value, field.name);
  }
  if (field.type === 'bool') {
    if (typeof value !== 'boolean') throw new RpcError(status.INVALID_ARGUMENT, `${field.name} must be boolean`);
    return value;
  }
  if (field.type === 'string' && typeof value !== 'string') {
    throw new RpcError(status.INVALID_ARGUMENT, `${field.name} must be a string`);
  }
  return value;
}

/** In protobuf JSON null leaves a field unset, except in a `Value`. Payload shorthand also gives null a meaning. */
function nullIsValue(field: ProtoFieldReflection, payloadShorthand: boolean): boolean {
  if (field.rule === 'repeated' || field.keyType || !field.resolvedType || !('fields' in field.resolvedType)) return false;
  return isWellKnown(field.resolvedType, 'Value') ||
    payloadShorthand && temporalPayloadType(field.resolvedType) !== undefined;
}

function fromProtoJson(
  type: ProtoMessageReflection,
  value: Record<string, unknown>,
  payloadShorthand = true,
): Record<string, unknown> {
  const output: Record<string, unknown> = {};
  for (const [key, item] of Object.entries(value)) {
    const field = findField(type, key);
    if (!field) throw new RpcError(status.INVALID_ARGUMENT, `Unknown field ${key} for ${type.fullName}`);
    if (item === null && !nullIsValue(field, payloadShorthand)) continue;
    output[field.name] = fromFieldJson(field, item, payloadShorthand);
  }
  return output;
}

function integerResponseValue(type: string, value: unknown, field: string): number | string {
  let text: string;
  if (typeof value === 'number') {
    if (!Number.isSafeInteger(value)) {
      throw new RpcError(status.INTERNAL, `Response ${field} must be an exactly represented integer`);
    }
    text = String(value);
  }
  else if (typeof value === 'bigint' || typeof value === 'string') text = String(value);
  else if (value !== null && typeof value === 'object' && typeof value.toString === 'function') text = value.toString();
  else throw new RpcError(status.INTERNAL, `Response ${field} must be an integer`);
  if (!/^-?\d+$/.test(text)) throw new RpcError(status.INTERNAL, `Response ${field} must be an integer`);
  const unsigned = type === 'uint32' || type === 'fixed32' || type === 'uint64' || type === 'fixed64';
  const wide = type === 'int64' || type === 'uint64' || type === 'sint64' || type === 'fixed64' || type === 'sfixed64';
  const integerText = normalizeIntegerText(text);
  if (integerText.replace(/^-/, '').length > (wide ? 20 : 10)) {
    throw new RpcError(status.INTERNAL, `Response ${field} is outside the ${type} range`);
  }
  const integer = BigInt(integerText);
  const bits = wide ? 64n : 32n;
  const minimum = unsigned ? 0n : -(1n << (bits - 1n));
  const maximum = unsigned ? (1n << bits) - 1n : (1n << (bits - 1n)) - 1n;
  if (integer < minimum || integer > maximum) {
    throw new RpcError(status.INTERNAL, `Response ${field} is outside the ${type} range`);
  }
  return wide ? integer.toString() : Number(integer);
}

function integerResponseComponent(type: string, value: unknown, field: string): number {
  const converted = integerResponseValue(type, value, field);
  const integer = Number(converted);
  if (!Number.isSafeInteger(integer)) {
    throw new RpcError(status.INTERNAL, `Response ${field} must be an exactly represented integer`);
  }
  return integer;
}

function timestampToJson(value: unknown): string {
  if (!isRecord(value)) throw new RpcError(status.INTERNAL, 'Response timestamp is malformed');
  const seconds = integerResponseComponent('int64', value.seconds ?? 0, 'timestamp seconds');
  const nanos = integerResponseComponent('int32', value.nanos ?? 0, 'timestamp nanos');
  if (seconds < -62_135_596_800 || seconds > 253_402_300_799 || nanos < 0 || nanos >= 1_000_000_000) {
    throw new RpcError(status.INTERNAL, 'Response timestamp is outside the supported range');
  }
  const date = new Date(seconds * 1000);
  if (!Number.isFinite(date.getTime())) throw new RpcError(status.INTERNAL, 'Response timestamp is outside the supported range');
  const fraction = String(nanos).padStart(9, '0').replace(/0+$/, '');
  return `${date.toISOString().replace(/\.\d{3}Z$/, '')}${fraction ? `.${fraction}` : ''}Z`;
}

function durationToJson(value: unknown): string {
  if (!isRecord(value)) throw new RpcError(status.INTERNAL, 'Response duration is malformed');
  const seconds = integerResponseComponent('int64', value.seconds ?? 0, 'duration seconds');
  const nanos = integerResponseComponent('int32', value.nanos ?? 0, 'duration nanos');
  if (Math.abs(seconds) > 315_576_000_000 || Math.abs(nanos) >= 1_000_000_000 ||
    seconds > 0 && nanos < 0 || seconds < 0 && nanos > 0) {
    throw new RpcError(status.INTERNAL, 'Response duration is outside the supported range');
  }
  const negative = seconds < 0 || nanos < 0;
  const absoluteSeconds = Math.abs(seconds);
  const absoluteNanos = Math.abs(nanos);
  const fraction = String(absoluteNanos).padStart(9, '0').replace(/0+$/, '');
  return `${negative ? '-' : ''}${absoluteSeconds}${fraction ? `.${fraction}` : ''}s`;
}

function valueToJson(value: Record<string, unknown>): unknown {
  if (value.nullValue !== undefined) return null;
  if (value.numberValue !== undefined) return value.numberValue;
  if (value.stringValue !== undefined) return value.stringValue;
  if (value.boolValue !== undefined) return value.boolValue;
  if (isRecord(value.structValue)) return structToJson(value.structValue);
  if (isRecord(value.listValue)) return listValueToJson(value.listValue);
  return null;
}

function structToJson(value: Record<string, unknown>): Record<string, unknown> {
  const fields = isRecord(value.fields) ? value.fields : {};
  return Object.fromEntries(Object.entries(fields).map(([key, item]) => [key, isRecord(item) ? valueToJson(item) : item]));
}

function listValueToJson(value: Record<string, unknown>): unknown[] {
  const items = Array.isArray(value.values) ? value.values : [];
  return items.map(item => isRecord(item) ? valueToJson(item) : item);
}

function toWellKnownJson(type: ProtoMessageReflection, value: unknown, payloadShorthand = true): unknown {
  if (isWellKnown(type, 'Timestamp')) return timestampToJson(value);
  if (isWellKnown(type, 'Duration')) return durationToJson(value);
  if (isWellKnown(type, 'Empty')) return {};
  if (isWellKnown(type, 'FieldMask')) {
    const paths = isRecord(value) && Array.isArray(value.paths) ? value.paths : [];
    return paths.map(path => String(path).replace(/_([a-z0-9])/g, (_match, letter: string) => letter.toUpperCase())).join(',');
  }
  if (isWellKnown(type, 'Struct')) return isRecord(value) ? structToJson(value) : {};
  if (isWellKnown(type, 'ListValue')) return isRecord(value) ? listValueToJson(value) : [];
  if (isWellKnown(type, 'Value')) return isRecord(value) ? valueToJson(value) : null;
  if (isWellKnown(type, 'Any')) {
    if (!isRecord(value)) return {};
    const typeUrl = String(value.type_url ?? value.typeUrl ?? '');
    const typeName = typeUrl.split('/').at(-1) ?? '';
    const bytes = value.value instanceof Uint8Array ? value.value : Buffer.from(String(value.value ?? ''), 'base64');
    try {
      const embedded = (temporalProtoRoot as unknown as { lookupType(name: string): ProtoMessageReflection }).lookupType(typeName);
      const decoded = embedded.decode?.(bytes);
      if (decoded && anyUsesSpecialJson(embedded)) {
        const special = toWellKnownJson(embedded, decoded);
        return { '@type': typeUrl, value: special };
      }
      return { '@type': typeUrl, ...(decoded ? toProtoJson(embedded, decoded as Record<string, unknown>, payloadShorthand) : {}) };
    } catch {
      return { '@type': typeUrl, value: Buffer.from(bytes).toString('base64') };
    }
  }
  const wrapper = /google\.protobuf\.(Double|Float|Int64|UInt64|Int32|UInt32|Bool|String|Bytes)Value$/.test(type.fullName);
  if (wrapper) {
    const wrapped = isRecord(value) ? value.value ?? null : null;
    if (type.fullName.endsWith('.BytesValue')) {
      if (wrapped === null) return null;
      const bytes = wrapped instanceof Uint8Array ? Buffer.from(wrapped) : Buffer.from(String(wrapped), 'base64');
      return bytes.toString('base64');
    }
    if (type.fullName.endsWith('.Int64Value')) return wrapped === null ? null : integerResponseValue('int64', wrapped, 'Int64Value');
    if (type.fullName.endsWith('.UInt64Value')) return wrapped === null ? null : integerResponseValue('uint64', wrapped, 'UInt64Value');
    if (/\.(?:Double|Float)Value$/.test(type.fullName)) return wrapped === null ? null : floatingJsonOutput(wrapped);
    if (type.fullName.endsWith('.Int32Value')) return wrapped === null ? null : integerResponseValue('int32', wrapped, 'Int32Value');
    if (type.fullName.endsWith('.UInt32Value')) return wrapped === null ? null : integerResponseValue('uint32', wrapped, 'UInt32Value');
    return wrapped;
  }
  return undefined;
}

function payloadToJson(value: unknown): { handled: boolean; value?: unknown } {
  if (!isRecord(value) || !isRecord(value.metadata)) return { handled: false };
  const bytes = (item: unknown): Buffer | undefined => item instanceof Uint8Array
    ? Buffer.from(item) : decodePayloadBase64(item);
  const encoding = bytes(value.metadata.encoding)?.toString('utf8');
  const keys = Object.keys(value.metadata);
  if (encoding === 'binary/null') return { handled: true, value: null };
  if (encoding !== 'json/plain' && encoding !== 'json/protobuf') return { handled: false };
  const messageType = bytes(value.metadata.messageType)?.toString('utf8');
  if (encoding === 'json/plain' ? keys.length !== 1 : keys.length !== 2 || !messageType) return { handled: false };
  const data = bytes(value.data);
  if (!data) return { handled: false };
  let decoded: unknown;
  try { decoded = parseJsonKeepingNumbers(data.toString('utf8')); } catch (error) {
    // Nested too deeply to read with its numbers intact: return the protobuf payload object instead of the shorthand.
    if (error instanceof RangeError) return { handled: false };
    throw new RpcError(status.INTERNAL, 'Response payload contains invalid JSON');
  }
  if (encoding === 'json/protobuf') {
    if (!isRecord(decoded)) return { handled: false };
    return { handled: true, value: { ...decoded, _protoMessageType: messageType } };
  }
  return { handled: true, value: decoded };
}

function toFieldJson(field: ProtoFieldReflection, value: unknown, payloadShorthand = true): unknown {
  if (value === undefined || value === null) return undefined;
  if (field.rule === 'repeated') {
    if (!Array.isArray(value)) return [];
    return value.map(item => toFieldJson(withoutCollection(field), item, payloadShorthand));
  }
  if (field.keyType) {
    if (!isRecord(value)) return {};
    return Object.fromEntries(Object.entries(value).map(([key, item]) => [
      key,
      toFieldJson(withoutCollection(field), item, payloadShorthand),
    ]));
  }
  if (isEnum(field.resolvedType)) {
    const numeric = Number(integerResponseValue('int32', value, field.name));
    return Object.entries(field.resolvedType.values).find(([, enumValue]) => enumValue === numeric)?.[0] ?? numeric;
  }
  if (field.type === 'bytes') {
    const bytes = value instanceof Uint8Array ? Buffer.from(value) : Buffer.from(String(value), 'base64');
    return bytes.toString('base64');
  }
  if (field.resolvedType && 'fields' in field.resolvedType) {
    const payloadType = temporalPayloadType(field.resolvedType);
    if (payloadShorthand && payloadType === 'payload') {
      const payload = payloadToJson(value);
      if (payload.handled) return payload.value;
    }
    if (payloadShorthand && payloadType === 'payloads' && isRecord(value) && Array.isArray(value.payloads)) {
      const payloads = value.payloads.map(payloadToJson);
      if (payloads.every(payload => payload.handled)) return payloads.map(payload => payload.value);
    }
    const special = toWellKnownJson(field.resolvedType, value, payloadShorthand);
    return special === undefined ? toProtoJson(field.resolvedType, value as Record<string, unknown>, payloadShorthand) : special;
  }
  if (['int64', 'uint64', 'sint64', 'fixed64', 'sfixed64'].includes(field.type)) {
    return integerResponseValue(field.type, value, field.name);
  }
  if (['int32', 'uint32', 'sint32', 'fixed32', 'sfixed32'].includes(field.type)) {
    return integerResponseValue(field.type, value, field.name);
  }
  if (field.type === 'float' || field.type === 'double') return floatingJsonOutput(value);
  return value;
}

function toProtoJson(type: ProtoMessageReflection, value: Record<string, unknown>, payloadShorthand = true): Record<string, unknown> {
  const output: Record<string, unknown> = {};
  for (const field of fieldsOf(type)) {
    const fieldValue = value[field.name] ?? value[field.protoName ?? ''];
    const jsonValue = toFieldJson(field, fieldValue, payloadShorthand);
    if (jsonValue !== undefined) output[field.jsonName ?? field.name] = jsonValue;
  }
  return output;
}

function extractBindings(method: ProtoMethodReflection): HttpBinding[] {
  const option = method.parsedOptions?.find(item => item[googleHttpRuleName] !== undefined)?.[googleHttpRuleName];
  if (!isRecord(option)) return [];
  const bindings: HttpBinding[] = [];
  const visit = (rule: Record<string, unknown>): void => {
    for (const verb of supportedVerbs) {
      const template = rule[verb];
      if (typeof template === 'string') {
        const binding: HttpBinding = { verb: verb.toUpperCase(), template, ...(typeof rule.body === 'string' ? { body: rule.body } : {}) };
        bindings.push(binding);
      }
    }
    if (isRecord(rule.custom) && typeof rule.custom.kind === 'string' && typeof rule.custom.path === 'string') {
      bindings.push({ verb: rule.custom.kind.toUpperCase(), template: rule.custom.path, ...(typeof rule.body === 'string' ? { body: rule.body } : {}) });
    }
    const additional = rule.additional_bindings;
    for (const nested of Array.isArray(additional) ? additional : additional ? [additional] : []) {
      if (isRecord(nested)) visit(nested);
    }
  };
  visit(option);
  return bindings;
}

function compileTemplate(template: string): { expression: RegExp; captures: string[] } {
  const captures: string[] = [];
  const escape = (value: string): string => value.replace(/([\\.^$|?*+()[\]{}])/g, '\\$1');
  let source = '';
  let offset = 0;
  const placeholder = /\{([^}]+)\}/g;
  for (const match of template.matchAll(placeholder)) {
    const content = match[1]!;
    const start = match.index;
    source += escape(template.slice(offset, start));
    const separator = content.indexOf('=');
    const field = separator < 0 ? content : content.slice(0, separator);
    const pattern = separator < 0 ? '*' : content.slice(separator + 1);
    captures.push(field);
    let patternSource = '';
    for (let index = 0; index < pattern.length; index++) {
      if (pattern[index] === '*' && pattern[index + 1] === '*') {
        patternSource += '.*';
        index++;
      } else if (pattern[index] === '*') patternSource += '[^/]+';
      else patternSource += escape(pattern[index]!);
    }
    source += '(' + patternSource + ')';
    offset = start + match[0].length;
  }
  source += escape(template.slice(offset));
  return { expression: new RegExp(`^${source}/?$`), captures };
}

function buildRoutes(services: HttpGatewayService[]): CompiledRoute[] {
  const routes: CompiledRoute[] = [];
  for (const service of services) {
    for (const method of Object.values(service.reflection.methods)) {
      const handlerName = method.name[0]!.toLowerCase() + method.name.slice(1);
      const handler = service.handlers[handlerName] as CompiledRoute['handler'] | undefined;
      if (!handler) continue;
      for (const binding of extractBindings(method)) {
        const { expression, captures } = compileTemplate(binding.template);
        const definition = service.serviceDefinition[handlerName] as { path?: string } | undefined;
        routes.push({
          ...binding,
          expression,
          captures,
          apiName: definition?.path ?? `/${service.reflection.fullName}/${method.name}`,
          method,
          handler,
        });
      }
    }
  }
  routes.sort((left, right) => right.template.length - left.template.length);
  const seen = new Set<string>();
  for (const route of routes) {
    const key = `${route.verb} ${route.template}`;
    if (seen.has(key)) throw new Error(`HTTP API route ${key} is registered more than once`);
    seen.add(key);
  }
  return routes;
}

function assignPathValue(target: Record<string, unknown>, type: ProtoMessageReflection, path: string, value: unknown): void {
  const segments = path.split('.');
  let cursor = target;
  let message = type;
  for (let index = 0; index < segments.length; index++) {
    const field = findField(message, segments[index]!);
    if (!field) throw new RpcError(status.INVALID_ARGUMENT, `Unknown field ${segments.slice(0, index + 1).join('.')} for ${message.fullName}`);
    if (index === segments.length - 1) {
      cursor[field.name] = field.type === 'bool' && typeof value === 'string'
        ? parseHttpBoolean(value, field.name)
        : value;
      return;
    }
    if (!field.resolvedType || !('fields' in field.resolvedType)) {
      throw new RpcError(status.INVALID_ARGUMENT, `${segments.slice(0, index + 1).join('.')} is not a message field`);
    }
    if (!isRecord(cursor[field.name])) cursor[field.name] = {};
    cursor = cursor[field.name] as Record<string, unknown>;
    message = field.resolvedType;
  }
}

function parseHttpBoolean(value: unknown, field: string): boolean {
  if (value === true || value === 'true') return true;
  if (value === false || value === 'false') return false;
  throw new RpcError(status.INVALID_ARGUMENT, `${field} must be true or false`);
}

const forbiddenObjectKeys = new Set(['__proto__', 'constructor', 'prototype']);

/** Copies own enumerable keys only, rejecting keys that could reach or replace an object prototype. */
export function assignOwnJsonProperties(target: Record<string, unknown>, source: Record<string, unknown>): void {
  for (const key of Object.keys(source)) {
    if (forbiddenObjectKeys.has(key)) {
      throw new RpcError(status.INVALID_ARGUMENT, `Request body contains the reserved property ${key}`);
    }
    Object.defineProperty(target, key, { value: source[key], enumerable: true, writable: true, configurable: true });
  }
}

function setBodyPath(target: Record<string, unknown>, type: ProtoMessageReflection, path: string, value: unknown): void {
  if (path === '*') {
    if (!isRecord(value)) throw new RpcError(status.INVALID_ARGUMENT, 'Request body must be a JSON object');
    assignOwnJsonProperties(target, value);
    return;
  }
  if (!isRecord(value)) throw new RpcError(status.INVALID_ARGUMENT, 'Request body must be a JSON object');
  assignPathValue(target, type, path, value);
}

/**
 * The request's headers as gRPC call metadata. Headers about the HTTP connection itself are left out: HTTP/2 forbids
 * them, and sending one to the History service makes the gRPC client drop its shared connection. A value with
 * characters gRPC metadata cannot carry, such as an accented city name added by a proxy, is left out too.
 */
export function httpRequestMetadata(
  request: IncomingMessage,
  options: { skipInvalidBinary?: boolean } = {},
): Metadata {
  const metadata = new Metadata();
  const connectionHeaders = connectionNominatedHeaderNames([['connection', request.headers.connection ?? '']]);
  for (const [rawName, rawValue] of Object.entries(request.headers)) {
    const name = rawName.toLowerCase();
    if (!/^[0-9a-z_.-]+$/.test(name) || name.startsWith('grpc-') || name === 'content-type' ||
      isHopByHopHeader(name) || connectionHeaders.has(name) || isInternalOnlyMetadataKey(name)) continue;
    const values = Array.isArray(rawValue) ? rawValue : rawValue === undefined ? [] : [rawValue];
    for (const value of values) {
      if (name.endsWith('-bin')) {
        const bytes = decodeBase64(value);
        if (bytes) metadata.add(name, bytes);
        else if (!options.skipInvalidBinary) {
          throw new RpcError(status.INVALID_ARGUMENT, `Binary metadata ${name} must be base64 encoded`);
        }
      } else if (/^[ -~]*$/.test(value)) {
        metadata.add(name, value);
      }
    }
  }
  return metadata;
}

/** The URL of a request, or undefined when its target is malformed. A target such as `//x` is a path, not a host. */
export function httpRequestUrl(request: IncomingMessage): URL | undefined {
  const target = request.url ?? '/';
  try {
    return target.startsWith('/') ? new URL(`http://localhost${target}`) : new URL(target, 'http://localhost');
  } catch {
    return undefined;
  }
}

interface ParsedIpAddress {
  version: 4 | 6;
  value: bigint;
}

function parseIpAddress(address: string): ParsedIpAddress | undefined {
  let normalized = address.trim().toLowerCase().replace(/^\[(.*)\]$/, '$1');
  const zone = normalized.indexOf('%');
  if (zone >= 0) normalized = normalized.slice(0, zone);
  const version = isIP(normalized);
  if (version === 4) {
    const octets = normalized.split('.').map(Number);
    const value = octets.reduce((result, octet) => (result << 8n) | BigInt(octet), 0n);
    return { version: 4, value };
  }
  if (version !== 6) return undefined;
  if (normalized.includes('.')) {
    const lastColon = normalized.lastIndexOf(':');
    const ipv4 = parseIpAddress(normalized.slice(lastColon + 1));
    if (!ipv4 || ipv4.version !== 4) return undefined;
    const high = Number(ipv4.value >> 16n).toString(16);
    const low = Number(ipv4.value & 0xffffn).toString(16);
    normalized = `${normalized.slice(0, lastColon + 1)}${high}:${low}`;
  }
  const compression = normalized.indexOf('::');
  let groups: string[];
  if (compression >= 0) {
    const left = normalized.slice(0, compression).split(':').filter(Boolean);
    const right = normalized.slice(compression + 2).split(':').filter(Boolean);
    const zeroCount = 8 - left.length - right.length;
    if (zeroCount < 1) return undefined;
    groups = [...left, ...Array.from({ length: zeroCount }, () => '0'), ...right];
  } else {
    groups = normalized.split(':');
    if (groups.length !== 8) return undefined;
  }
  if (groups.length !== 8 || groups.some(group => !/^[\da-f]{1,4}$/.test(group))) return undefined;
  const segments = groups.map(group => Number.parseInt(group, 16));
  const value = segments.reduce((result, segment) => (result << 16n) | BigInt(segment), 0n);
  if (segments.slice(0, 5).every(segment => segment === 0) && segments[5] === 0xffff) {
    return { version: 4, value: (BigInt(segments[6]!) << 16n) | BigInt(segments[7]!) };
  }
  return { version: 6, value };
}

function parseCidr(cidr: string): { version: 4 | 6; value: bigint; prefix: number } | undefined {
  const [address, prefixText, extra] = cidr.trim().split('/');
  if (!address || extra !== undefined) return undefined;
  const parsed = parseIpAddress(address);
  if (!parsed) return undefined;
  const bits = parsed.version === 4 ? 32 : 128;
  if (prefixText !== undefined && !/^\d+$/.test(prefixText)) return undefined;
  const prefix = prefixText === undefined ? bits : Number(prefixText);
  if (!Number.isInteger(prefix) || prefix < 0 || prefix > bits) return undefined;
  return { ...parsed, prefix };
}

/** Validates proxy CIDRs for every HTTP route that shares the peer trust policy. */
export function validateTrustedProxyCidrs(cidrs: readonly string[]): void {
  for (const cidr of cidrs) {
    if (!parseCidr(cidr)) throw new Error(`Invalid trusted proxy CIDR: ${cidr}`);
  }
}

function addressMatchesCidr(address: string | undefined, cidr: string): boolean {
  if (!address) return false;
  const parsedAddress = parseIpAddress(address);
  const parsedCidr = parseCidr(cidr);
  if (!parsedAddress || !parsedCidr || parsedAddress.version !== parsedCidr.version) return false;
  const bits = parsedAddress.version === 4 ? 32 : 128;
  const shift = BigInt(bits - parsedCidr.prefix);
  return (parsedAddress.value >> shift) === (parsedCidr.value >> shift);
}

export function isLoopbackAddress(address: string | undefined): boolean {
  if (address?.trim().toLowerCase() === 'localhost') return true;
  const parsed = address ? parseIpAddress(address) : undefined;
  if (!parsed) return false;
  return parsed.version === 4 ? (parsed.value >> 24n) === 127n : parsed.value === 1n;
}

export function isTrustedProxyPeer(address: string | undefined, trustedProxyCidrs: string[]): boolean {
  return trustedProxyCidrs.some(cidr => addressMatchesCidr(address, cidr));
}

export function isRemoteHttpClient(
  peerAddress: string | undefined,
  forwardedFor: string | string[] | undefined,
  trustProxyTls: boolean,
  trustedProxyCidrs: string[],
): boolean {
  if (!trustProxyTls || !isTrustedProxyPeer(peerAddress, trustedProxyCidrs)) {
    return !isLoopbackAddress(peerAddress);
  }
  const clientAddress = forwardedClientAddress(peerAddress, forwardedFor, trustedProxyCidrs);
  return !isLoopbackAddress(clientAddress);
}

export function usesTrustedProxyTls(
  peerAddress: string | undefined,
  forwardedProto: string | string[] | undefined,
  trustProxyTls: boolean,
  trustedProxyCidrs: string[],
): boolean {
  return trustProxyTls && isTrustedProxyPeer(peerAddress, trustedProxyCidrs) &&
    typeof forwardedProto === 'string' && forwardedProto.trim().toLowerCase() === 'https';
}

export interface HttpPeerPolicy {
  trustProxyTls: boolean;
  trustedProxyCidrs: string[];
  /** Whether a loopback client address counts as local (see HttpGatewayOptions.trustLoopback). */
  trustLoopback: boolean;
}

export interface HttpPeerClassification {
  remote: boolean;
  encrypted: boolean;
  clientAddress: string | undefined;
}

/** Loopback is only trusted when no same-host proxy or authorization configuration says otherwise. */
export function defaultTrustLoopback(trustProxyTls: boolean, authorizationEnabled: boolean): boolean {
  return !trustProxyTls && !authorizationEnabled;
}

/**
 * Decides whether a request comes from a remote client and whether it arrived over TLS. Forwarded headers are
 * honored only from configured trusted proxies; loopback clients are local only when the policy trusts loopback.
 */
export function classifyHttpPeer(
  request: Pick<IncomingMessage, 'socket' | 'headers'>,
  policy: HttpPeerPolicy,
): HttpPeerClassification {
  const peerAddress = request.socket.remoteAddress;
  const trustedProxy = policy.trustProxyTls && isTrustedProxyPeer(peerAddress, policy.trustedProxyCidrs);
  const forwardedProto = trustedProxy && typeof request.headers['x-forwarded-proto'] === 'string'
    ? request.headers['x-forwarded-proto'].trim().toLowerCase() : '';
  const encrypted = Boolean((request.socket as { encrypted?: boolean }).encrypted) || forwardedProto === 'https';
  const clientAddress = trustedProxy
    ? forwardedClientAddress(peerAddress, request.headers['x-forwarded-for'], policy.trustedProxyCidrs)
    : peerAddress;
  return { remote: !(policy.trustLoopback && isLoopbackAddress(clientAddress)), encrypted, clientAddress };
}

function forwardedClientAddress(
  peerAddress: string | undefined,
  forwardedHeader: string | string[] | undefined,
  trustedProxyCidrs: string[],
): string | undefined {
  if (!peerAddress || typeof forwardedHeader !== 'string') return undefined;
  const forwarded = forwardedHeader.split(',').map(value => value.trim());
  if (forwarded.length === 0 || forwarded.some(value => !parseIpAddress(value))) return undefined;
  let clientAddress = peerAddress;
  for (let index = forwarded.length - 1; index >= 0; index -= 1) {
    if (!trustedProxyCidrs.some(cidr => addressMatchesCidr(clientAddress, cidr))) break;
    clientAddress = forwarded[index]!;
  }
  return clientAddress;
}

function httpStatusForGrpc(code: number): number {
  switch (code) {
    case status.INVALID_ARGUMENT: return 400;
    case status.UNAUTHENTICATED: return 401;
    case status.PERMISSION_DENIED: return 403;
    case status.NOT_FOUND: return 404;
    case status.ALREADY_EXISTS:
    case status.ABORTED: return 409;
    case status.FAILED_PRECONDITION:
    case status.OUT_OF_RANGE: return 400;
    case status.RESOURCE_EXHAUSTED: return 429;
    case status.CANCELLED: return 499;
    case status.DEADLINE_EXCEEDED: return 504;
    case status.UNIMPLEMENTED: return 501;
    case status.UNAVAILABLE: return 503;
    default: return 500;
  }
}

export function grpcStatusName(code: number): string {
  const names: Record<number, string> = {
    [status.CANCELLED]: 'CANCELLED', [status.INVALID_ARGUMENT]: 'INVALID_ARGUMENT',
    [status.DEADLINE_EXCEEDED]: 'DEADLINE_EXCEEDED', [status.NOT_FOUND]: 'NOT_FOUND',
    [status.ALREADY_EXISTS]: 'ALREADY_EXISTS', [status.PERMISSION_DENIED]: 'PERMISSION_DENIED',
    [status.RESOURCE_EXHAUSTED]: 'RESOURCE_EXHAUSTED', [status.FAILED_PRECONDITION]: 'FAILED_PRECONDITION',
    [status.ABORTED]: 'ABORTED', [status.OUT_OF_RANGE]: 'OUT_OF_RANGE', [status.UNIMPLEMENTED]: 'UNIMPLEMENTED',
    [status.INTERNAL]: 'INTERNAL', [status.UNAVAILABLE]: 'UNAVAILABLE', [status.DATA_LOSS]: 'DATA_LOSS',
    [status.UNAUTHENTICATED]: 'UNAUTHENTICATED',
  };
  return names[code] ?? 'UNKNOWN';
}

function hasJsonContentType(request: IncomingMessage): boolean {
  const contentType = String(request.headers['content-type'] ?? '').split(';')[0]!.trim().toLowerCase();
  return /^application\/json(?:\+(?:pretty|no-payload-shorthand))*$/.test(contentType) ||
    contentType.endsWith('+json');
}

async function readJsonBody(
  request: IncomingMessage,
  response: ServerResponse,
  maxBytes: number,
  bodyBudgetLease: InboundBodyBudgetLease,
): Promise<unknown> {
  const chunks: Buffer[] = [];
  let totalBytes = 0;
  const contentTypeValid = hasJsonContentType(request);
  const contentLengthHeader = request.headers['content-length'];
  const contentLength = typeof contentLengthHeader === 'string' ? Number(contentLengthHeader) : undefined;
  if (contentLength !== undefined && contentLength > maxBytes) {
    closeHttpRequestAfterResponse(request, response);
    throw new RpcError(status.RESOURCE_EXHAUSTED, `Request body exceeds ${maxBytes} byte limit`);
  }
  if (contentLength !== undefined && contentLength > 0 && !contentTypeValid) {
    closeHttpRequestAfterResponse(request, response);
    throw new RpcError(status.INVALID_ARGUMENT, 'Content-Type must be application/json');
  }
  const knownContentLength = typeof contentLength === 'number' &&
    Number.isSafeInteger(contentLength) && contentLength >= 0;
  const upfrontReservationBytes = contentTypeValid ? inboundBodyReservationBytes(request) : 0;
  if (upfrontReservationBytes > 0 && !bodyBudgetLease.tryReserve(upfrontReservationBytes)) {
    rejectHttpBodyBudgetExhausted(request, response);
  }
  for await (const chunk of request.iterator({ destroyOnReturn: false })) {
    if (response.destroyed || response.writableEnded) {
      throw new RpcError(status.CANCELLED, 'HTTP request was cancelled');
    }
    const bytes = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk);
    totalBytes += bytes.length;
    if (totalBytes > maxBytes) {
      closeHttpRequestAfterResponse(request, response);
      throw new RpcError(status.RESOURCE_EXHAUSTED, `Request body exceeds ${maxBytes} byte limit`);
    }
    if (contentTypeValid && !knownContentLength && !bodyBudgetLease.tryReserve(bytes.length)) {
      rejectHttpBodyBudgetExhausted(request, response);
    }
    if (contentTypeValid) chunks.push(bytes);
  }
  if (totalBytes === 0) return {};
  if (!contentTypeValid) throw new RpcError(status.INVALID_ARGUMENT, 'Content-Type must be application/json');
  let requestText: string;
  try {
    requestText = new TextDecoder('utf-8', { fatal: true, ignoreBOM: true }).decode(Buffer.concat(chunks, totalBytes));
  } catch {
    throw new RpcError(status.INVALID_ARGUMENT, 'Request body is not valid UTF-8');
  }
  let value: unknown;
  try {
    value = parseJsonKeepingNumbers(requestText, assertHttpJsonNestingDepth);
  } catch (error) {
    if (error instanceof RpcError) throw error;
    throw new RpcError(status.INVALID_ARGUMENT, 'Request body is not valid JSON');
  }
  if (!isRecord(value)) throw new RpcError(status.INVALID_ARGUMENT, 'Request body must be a JSON object');
  return value;
}

function rejectHttpBodyBudgetExhausted(request: IncomingMessage, response: ServerResponse): never {
  if (!response.destroyed && !response.writableEnded) {
    closeHttpRequestAfterResponse(request, response);
    response.writeHead(503, {
      'content-type': 'application/json; charset=utf-8',
      'cache-control': 'no-store',
      'retry-after': '1',
    }).end(JSON.stringify({
      code: status.UNAVAILABLE,
      status: grpcStatusName(status.UNAVAILABLE),
      message: 'HTTP request body capacity is full',
    }));
  }
  throw new RpcError(status.UNAVAILABLE, 'HTTP request body capacity is full');
}

async function rejectUnexpectedBody(
  request: IncomingMessage,
  response: ServerResponse,
  maxBytes: number,
): Promise<void> {
  let totalBytes = 0;
  const contentLengthHeader = request.headers['content-length'];
  const contentLength = typeof contentLengthHeader === 'string' ? Number(contentLengthHeader) : undefined;
  if (contentLength !== undefined && contentLength > maxBytes) {
    closeHttpRequestAfterResponse(request, response);
    throw new RpcError(status.RESOURCE_EXHAUSTED, `Request body exceeds ${maxBytes} byte limit`);
  }
  if (contentLength !== undefined && contentLength > 0) {
    closeHttpRequestAfterResponse(request, response);
    throw new RpcError(status.INVALID_ARGUMENT, 'This method does not accept a request body');
  }
  for await (const chunk of request.iterator({ destroyOnReturn: false })) {
    totalBytes += Buffer.isBuffer(chunk) ? chunk.length : Buffer.byteLength(String(chunk));
    if (totalBytes > maxBytes) {
      closeHttpRequestAfterResponse(request, response);
      throw new RpcError(status.RESOURCE_EXHAUSTED, `Request body exceeds ${maxBytes} byte limit`);
    }
  }
  if (totalBytes > 0) throw new RpcError(status.INVALID_ARGUMENT, 'This method does not accept a request body');
}

async function withHttpRequestDeadline<T>(
  request: IncomingMessage,
  response: ServerResponse,
  deadlineMonotonicMs: number,
  operation: () => Promise<T>,
  onDeadline?: () => void,
): Promise<T> {
  let responseCloseScheduled = false;
  let timer: ReturnType<typeof setTimeout> | undefined;
  const deadlineError = (): RpcError => {
    if (!responseCloseScheduled) {
      responseCloseScheduled = true;
      request.pause();
      closeHttpRequestAfterResponse(request, response);
      if (onDeadline) queueMicrotask(onDeadline);
    }
    return new RpcError(status.DEADLINE_EXCEEDED, 'Request deadline exceeded');
  };
  if (performance.now() >= deadlineMonotonicMs) throw deadlineError();
  const timeout = new Promise<never>((_resolve, reject) => {
    const armTimer = (): void => {
      const remainingMs = deadlineMonotonicMs - performance.now();
      if (remainingMs <= 0) {
        reject(deadlineError());
        return;
      }
      timer = setTimeout(armTimer, Math.min(remainingMs, MAX_NODE_TIMER_DELAY_MS));
    };
    armTimer();
  });
  try {
    const result = await Promise.race([Promise.resolve().then(operation), timeout]);
    if (performance.now() >= deadlineMonotonicMs) throw deadlineError();
    return result;
  } catch (error) {
    if (performance.now() >= deadlineMonotonicMs) throw deadlineError();
    throw error;
  } finally {
    if (timer) clearTimeout(timer);
  }
}

function queryMessageUsesScalarJson(type: ProtoMessageReflection): boolean {
  return /^google\.protobuf\.(Timestamp|Duration|FieldMask|DoubleValue|FloatValue|Int64Value|UInt64Value|Int32Value|UInt32Value|BoolValue|StringValue|BytesValue)$/.test(
    type.fullName.replace(/^\./, ''),
  );
}

export class TemporalHttpGateway {
  private readonly routes: CompiledRoute[];
  private readonly requestConcurrencyLimiter: ConcurrencyLimiter;
  private readonly bodyConcurrencyLimiter: ConcurrencyLimiter;
  private readonly requestBodyBudget: InboundBodyBudget;

  constructor(private readonly services: HttpGatewayService[], private readonly options: HttpGatewayOptions) {
    this.routes = buildRoutes(services);
    this.requestConcurrencyLimiter = options.concurrencyLimiter ??
      new ConcurrencyLimiter(options.maxConcurrentRequests ?? 32);
    this.bodyConcurrencyLimiter = new ConcurrencyLimiter(
      Math.min(4096, Math.max(128, (options.maxConcurrentRequests ?? 32) * 4)),
    );
    this.requestBodyBudget = options.bodyBudget ?? new InboundBodyBudget(512 * 1024 * 1024);
    if (options.trustProxyTls === true && !options.trustedProxyCidrs?.length) {
      throw new Error('TEMPORAL_HTTP_API_TRUSTED_PROXIES is required when TEMPORAL_HTTP_API_TRUST_PROXY is enabled');
    }
    validateTrustedProxyCidrs(options.trustedProxyCidrs ?? []);
  }

  async handle(request: IncomingMessage, response: ServerResponse): Promise<boolean> {
    const url = httpRequestUrl(request);
    if (!url) throw new RpcError(status.INVALID_ARGUMENT, 'Request URL is not valid');
    const pathMatches = this.routes.filter(route => route.expression.test(url.pathname));
    if (pathMatches.length === 0) return false;
    const requestMethod = String(request.method ?? '').toUpperCase();
    const metricMethod = (supportedVerbs as readonly string[]).includes(requestMethod.toLowerCase()) ? requestMethod : 'OTHER';
    const finishMetric = this.options.metrics?.beginHttp(metricMethod, pathMatches[0]!.apiName);
    if (finishMetric) {
      let finished = false;
      const finish = (statusCode?: number): void => {
        if (finished) return;
        finished = true;
        finishMetric(statusCode);
      };
      response.once('finish', () => finish(response.statusCode));
      response.once('close', () => {
        if (!response.writableEnded) finish(undefined);
      });
    }
    const route = pathMatches.find(item => item.verb === String(request.method ?? '').toUpperCase());
    if (!route) {
      drainOrCloseRejectedHttpRequest(request, response);
      response.writeHead(405, { allow: [...new Set(pathMatches.map(item => item.verb))].join(', ') }).end();
      return true;
    }
    const call = new EventEmitter() as EventEmitter & { cancelled: boolean };
    call.cancelled = false;
    const markCancelled = (): void => {
      if (call.cancelled) return;
      call.cancelled = true;
      try {
        call.emit('cancelled', 'cancelled');
      } catch (error) {
        reportUnexpectedError(error, `${route.apiName} cancellation`);
      }
    };
    request.on('aborted', markCancelled);
    response.on('close', () => { if (!response.writableEnded) markCancelled(); });
    const peer = classifyHttpPeer(request, {
      trustProxyTls: this.options.trustProxyTls === true,
      trustedProxyCidrs: this.options.trustedProxyCidrs ?? [],
      trustLoopback: this.options.trustLoopback ??
        defaultTrustLoopback(this.options.trustProxyTls === true, this.options.authorizationEnabled === true),
    });
    const { remote, encrypted } = peer;
    if (remote && this.options.authorizationEnabled !== true) {
      drainOrCloseRejectedHttpRequest(request, response);
      response.writeHead(401, { 'content-type': 'application/json', 'cache-control': 'no-store' })
        .end(JSON.stringify({ code: 16, status: 'UNAUTHENTICATED', message: 'Remote HTTP API requests require configured authorization' }));
      return true;
    }
    if (remote && this.options.requireTlsForRemoteClients !== false && !encrypted) {
      drainOrCloseRejectedHttpRequest(request, response);
      response.writeHead(426, { 'content-type': 'application/json', 'cache-control': 'no-store' })
        .end(JSON.stringify({ code: 16, status: 'UNAUTHENTICATED', message: 'Remote HTTP API requests require HTTPS' }));
      return true;
    }
    const rejectCapacity = (): true => {
      drainOrCloseRejectedHttpRequest(request, response);
      response.writeHead(503, {
        'content-type': 'application/json; charset=utf-8',
        'cache-control': 'no-store',
        'retry-after': '1',
      }).end(JSON.stringify({
        code: status.UNAVAILABLE,
        status: grpcStatusName(status.UNAVAILABLE),
        message: 'HTTP API request capacity is full',
      }));
      return true;
    };
    const hasBody = Number(request.headers['content-length'] ?? 0) > 0 ||
      request.headers['transfer-encoding'] !== undefined;
    const releaseBodySlot = hasBody ? this.bodyConcurrencyLimiter.tryAcquire() : undefined;
    if (hasBody && !releaseBodySlot) {
      return rejectCapacity();
    }
    const slots: { releaseRequest?: () => void } = {};
    const bodyBudgetLease = this.requestBodyBudget.createLease();
    if (response.destroyed || response.writableEnded) {
      releaseBodySlot?.();
      bodyBudgetLease.release();
      return true;
    }
    const releaseOnResponseComplete = (): void => {
      response.off('finish', releaseOnResponseComplete);
      response.off('close', releaseOnResponseComplete);
      slots.releaseRequest?.();
      releaseBodySlot?.();
      bodyBudgetLease.release();
    };
    response.once('finish', releaseOnResponseComplete);
    response.once('close', releaseOnResponseComplete);
    const deadline = Date.now() + this.options.requestTimeoutMs;
    const deadlineMonotonicMs = performance.now() + this.options.requestTimeoutMs;
    const match = route.expression.exec(url.pathname)!;
    const rawRequest: Record<string, unknown> = {};
    const readBody = (): Promise<unknown> => route.body
      ? readJsonBody(request, response, this.options.maxRequestBytes, bodyBudgetLease)
      : rejectUnexpectedBody(request, response, this.options.maxRequestBytes).then(() => ({}));
    let body: unknown;
    try {
      body = await withHttpRequestDeadline(request, response, deadlineMonotonicMs, readBody);
    } finally {
      releaseBodySlot?.();
    }
    if (response.destroyed || response.writableEnded) return true;
    const releaseRequestSlot = this.requestConcurrencyLimiter.tryAcquire();
    if (!releaseRequestSlot) return rejectCapacity();
    slots.releaseRequest = releaseRequestSlot;
    if (route.body) setBodyPath(rawRequest, route.method.resolvedRequestType, route.body, body);
    for (const key of new Set(url.searchParams.keys())) {
      if (key === 'pretty' || key === 'noPayloadShorthand') continue;
      const fieldPath = key.split('.').map(camelCase).join('.');
      const current: unknown = fieldPath.split('.').reduce<unknown>((cursor, segment) =>
        isRecord(cursor) ? cursor[segment] : undefined, rawRequest);
      const values = url.searchParams.getAll(key);
      let parsed: unknown = values.length > 1 ? values : values[0] ?? '';
      const pathField = fieldPath.split('.').at(-1)!;
      let fieldType = route.method.resolvedRequestType;
      for (const segment of fieldPath.split('.').slice(0, -1)) {
        const field = findField(fieldType, segment);
        if (field?.resolvedType && 'fields' in field.resolvedType) fieldType = field.resolvedType;
      }
      const field = findField(fieldType, pathField);
      if (!field) throw new RpcError(status.INVALID_ARGUMENT, `Unknown query parameter ${key}`);
      const parseJsonParameter = (item: unknown): unknown => {
        if (typeof item !== 'string' || !field.resolvedType || !('fields' in field.resolvedType) ||
          queryMessageUsesScalarJson(field.resolvedType)) return item;
        try { return parseJsonKeepingNumbers(item, assertHttpJsonNestingDepth); } catch (error) {
          if (error instanceof RpcError) throw error;
          throw new RpcError(status.INVALID_ARGUMENT, `Query parameter ${key} must contain JSON`);
        }
      };
      if (field.rule === 'repeated') {
        parsed = (Array.isArray(parsed) ? parsed : [parsed]).map(parseJsonParameter);
        if (field.type === 'bool') parsed = (parsed as unknown[]).map(item => parseHttpBoolean(item, field.name));
      } else if (field.keyType) {
        if (typeof parsed === 'string') {
          try { parsed = parseJsonKeepingNumbers(parsed, assertHttpJsonNestingDepth); } catch (error) {
            if (error instanceof RpcError) throw error;
            throw new RpcError(status.INVALID_ARGUMENT, `Query parameter ${key} must contain a JSON object`);
          }
        }
      } else if (field.resolvedType && 'fields' in field.resolvedType && !queryMessageUsesScalarJson(field.resolvedType)) {
        parsed = parseJsonParameter(parsed);
      } else if (field.type === 'bool' && typeof parsed === 'string') {
        parsed = parseHttpBoolean(parsed, key);
      } else if (['int32', 'uint32', 'sint32', 'fixed32', 'sfixed32', 'float', 'double'].includes(field.type) && typeof parsed === 'string') {
        parsed = Number(parsed);
      }
      if (field.rule === 'repeated' && current !== undefined) {
        parsed = [...(Array.isArray(current) ? current : [current]), ...(Array.isArray(parsed) ? parsed : [parsed])];
      }
      assignPathValue(rawRequest, route.method.resolvedRequestType, fieldPath, parsed);
    }
    // Path parameters are applied last so they take precedence over body and query values.
    for (let index = 0; index < route.captures.length; index++) {
      let value: string;
      try { value = decodeURIComponent(match[index + 1]!); } catch {
        throw new RpcError(status.INVALID_ARGUMENT, 'Path contains invalid percent encoding');
      }
      assignPathValue(rawRequest, route.method.resolvedRequestType, route.captures[index]!, value);
    }
    assertHttpJsonNestingDepth(rawRequest);
    const payloadShorthand = !String(request.headers['content-type'] ?? '').toLowerCase().includes('no-payload-shorthand');
    const typedRequest = fromProtoJson(route.method.resolvedRequestType, rawRequest, payloadShorthand);
    const metadata = httpRequestMetadata(request);
    const remoteAddress = request.socket.remoteAddress;
    const remotePort = request.socket.remotePort;
    Object.assign(call, {
      request: typedRequest,
      metadata,
      getDeadline: () => deadline,
      getPath: () => route.apiName,
      // Same host:port shape as gRPC peers, so per-peer limits can strip the port consistently.
      getPeer: () => remoteAddress === undefined ? 'unknown'
        : remotePort === undefined ? remoteAddress
          : `${remoteAddress.includes(':') ? `[${remoteAddress}]` : remoteAddress}:${remotePort}`,
    });
    const unaryCall = call as unknown as ServerUnaryCall<Record<string, unknown>, unknown>;
    const handlerResult = await withHttpRequestDeadline(
      request,
      response,
      deadlineMonotonicMs,
      () => new Promise<unknown>((resolve, reject) => {
        try {
          route.handler(unaryCall, (error, result) => error ? reject(error) : resolve(result));
        } catch (error) {
          reject(error);
        }
      }),
      markCancelled,
    );
    if (response.destroyed || response.writableEnded) return true;
    const accept = String(request.headers.accept ?? '').toLowerCase();
    const responseShorthand = !url.searchParams.has('noPayloadShorthand') && !accept.includes('no-payload-shorthand');
    const pretty = url.searchParams.has('pretty') || accept.includes('+pretty');
    const json = toProtoJson(route.method.resolvedResponseType, handlerResult as Record<string, unknown>, responseShorthand);
    if (performance.now() >= deadlineMonotonicMs) {
      markCancelled();
      closeHttpRequestAfterResponse(request, response);
      throw new RpcError(status.DEADLINE_EXCEEDED, 'Request deadline exceeded');
    }
    const serializedJson = JSON.stringify(json, null, pretty ? 2 : undefined);
    if (performance.now() >= deadlineMonotonicMs) {
      markCancelled();
      closeHttpRequestAfterResponse(request, response);
      throw new RpcError(status.DEADLINE_EXCEEDED, 'Request deadline exceeded');
    }
    const contentType = `application/json${pretty ? '+pretty' : ''}${responseShorthand ? '' : '+no-payload-shorthand'}`;
    response.writeHead(200, { 'content-type': `${contentType}; charset=utf-8`, 'cache-control': 'no-store' })
      .end(serializedJson);
    return true;
  }

  async handleSafely(request: IncomingMessage, response: ServerResponse): Promise<boolean> {
    try {
      return await this.handle(request, response);
    } catch (error) {
      if (response.destroyed || response.writableEnded) return true;
      drainOrCloseRejectedHttpRequest(request, response);
      const serviceError = asServiceError(error, request.url ?? 'HTTP API');
      const code = Number(serviceError.code ?? status.INTERNAL);
      const message = serviceError.details || serviceError.message || 'Request failed';
      const errorIdValue = serviceError.metadata?.get('temporal-error-id')[0];
      const errorId = typeof errorIdValue === 'string' ? errorIdValue : undefined;
      response.writeHead(httpStatusForGrpc(code), {
        'content-type': 'application/json; charset=utf-8',
        'cache-control': 'no-store',
        ...(errorId ? { 'temporal-error-id': errorId } : {}),
      }).end(JSON.stringify({ code, status: grpcStatusName(code), message, ...(errorId ? { errorId } : {}) }));
      return true;
    }
  }
}
