import type { temporal as TemporalProto } from '@temporalio/proto';
import { temporal } from '../temporal-proto.js';
import { compareStringsOrdinal } from '../string-order.js';

export interface ProtoWireField {
  number: number;
  wireType: number;
  raw: Uint8Array;
  payload?: Uint8Array;
  varint?: bigint;
}

type ProtoField = ProtoWireField;

/** Builds the error raised for malformed protobuf input; callers choose their own error type. */
export type ProtoWireErrorFactory = (message: string) => Error;

const defaultProtoWireError: ProtoWireErrorFactory = message => new TypeError(message);

export interface WorkerDeploymentTaskQueueProjection {
  taskQueueType: number;
  deploymentName: string;
  routingConfig?: Uint8Array;
  upsertBuildIds?: string[];
  forgetBuildIds?: string[];
  removeDeployment?: boolean;
}

export interface WorkerDeploymentTaskQueueRoute {
  deploymentName: string;
  target?: { deploymentName: string; buildId: string };
  changedAt: number;
  updateAt: number;
  percentage?: number;
}

export interface WorkerDeploymentTaskQueueRoutingInfo {
  current: WorkerDeploymentTaskQueueRoute[];
  ramping: WorkerDeploymentTaskQueueRoute[];
}

export function readProtoVarint(
  bytes: Uint8Array,
  offset: number,
  createError: ProtoWireErrorFactory = defaultProtoWireError,
): { value: bigint; nextOffset: number } {
  let value = 0n;
  let shift = 0n;
  let cursor = offset;
  for (let count = 0; count < 10; count += 1) {
    const byte = bytes[cursor++];
    if (byte === undefined) throw createError('Task Queue User Data contains a truncated protobuf varint');
    value |= BigInt(byte & 0x7f) << shift;
    if ((byte & 0x80) === 0) return { value, nextOffset: cursor };
    shift += 7n;
  }
  throw createError('Task Queue User Data contains an oversized protobuf varint');
}

/**
 * The single protobuf wire-format parser for Task Queue User Data. Matching RPC handlers pass an
 * error factory so malformed input surfaces as INVALID_ARGUMENT instead of a TypeError.
 */
export function parseProtoWireFields(
  bytes: Uint8Array,
  createError: ProtoWireErrorFactory = defaultProtoWireError,
): ProtoWireField[] {
  const fields: ProtoWireField[] = [];
  let offset = 0;
  while (offset < bytes.length) {
    const start = offset;
    const tag = readProtoVarint(bytes, offset, createError);
    offset = tag.nextOffset;
    const number = Number(tag.value >> 3n);
    const wireType = Number(tag.value & 7n);
    if (number < 1) throw createError('Task Queue User Data contains an invalid protobuf tag');
    const field: ProtoWireField = { number, wireType, raw: new Uint8Array() };
    if (wireType === 0) {
      const value = readProtoVarint(bytes, offset, createError);
      field.varint = value.value;
      offset = value.nextOffset;
    } else if (wireType === 1 || wireType === 5) {
      offset += wireType === 1 ? 8 : 4;
    } else if (wireType === 2) {
      const length = readProtoVarint(bytes, offset, createError);
      offset = length.nextOffset;
      if (length.value > BigInt(bytes.length - offset)) {
        throw createError('Task Queue User Data contains a truncated protobuf field');
      }
      const end = offset + Number(length.value);
      field.payload = bytes.slice(offset, end);
      offset = end;
    } else {
      throw createError(`Task Queue User Data uses unsupported protobuf wire type ${wireType}`);
    }
    if (offset > bytes.length) throw createError('Task Queue User Data contains a truncated protobuf field');
    field.raw = bytes.slice(start, offset);
    fields.push(field);
  }
  return fields;
}

function parseFields(bytes: Uint8Array): ProtoField[] {
  return parseProtoWireFields(bytes);
}

export function encodeProtoVarint(value: bigint): Uint8Array {
  if (value < 0n) throw new RangeError('Protobuf varints must be non-negative');
  const bytes: number[] = [];
  let remaining = value;
  do {
    const byte = Number(remaining & 0x7fn);
    remaining >>= 7n;
    bytes.push(remaining === 0n ? byte : byte | 0x80);
  } while (remaining > 0n);
  return Uint8Array.from(bytes);
}

export function concatProtoBytes(...parts: Uint8Array[]): Uint8Array {
  const result = new Uint8Array(parts.reduce((total, part) => total + part.length, 0));
  let offset = 0;
  for (const part of parts) {
    result.set(part, offset);
    offset += part.length;
  }
  return result;
}

export function encodeProtoBytesField(number: number, bytes: Uint8Array): Uint8Array {
  return concatProtoBytes(encodeProtoVarint(BigInt((number << 3) | 2)), encodeProtoVarint(BigInt(bytes.length)), bytes);
}

export function encodeProtoVarintField(number: number, value: bigint): Uint8Array {
  return concatProtoBytes(encodeProtoVarint(BigInt(number << 3)), encodeProtoVarint(value));
}

export function encodeProtoStringField(number: number, value: string): Uint8Array {
  return encodeProtoBytesField(number, Buffer.from(value, 'utf8'));
}

function encodeMapEntry(key: string, value: Uint8Array): Uint8Array {
  return concatProtoBytes(encodeProtoStringField(1, key), encodeProtoBytesField(2, value));
}

function fieldBytes(fields: ProtoField[], number: number): Uint8Array | undefined {
  return fields.find(field => field.number === number && field.wireType === 2)?.payload;
}

function fieldNumber(fields: ProtoField[], number: number): number {
  const value = fields.find(field => field.number === number && field.wireType === 0)?.varint ?? 0n;
  return Number(value);
}

function mapEntry(bytes: Uint8Array): { key: number | string; value: Uint8Array } {
  const fields = parseFields(bytes);
  const keyField = fields.find(field => field.number === 1);
  const value = fields.find(field => field.number === 2 && field.wireType === 2)?.payload ?? new Uint8Array();
  if (keyField?.wireType === 0) return { key: Number(keyField.varint ?? 0n), value };
  if (keyField?.wireType === 2) return { key: Buffer.from(keyField.payload ?? []).toString('utf8'), value };
  return { key: '', value };
}

function mapEntries(fields: ProtoField[], number: number): Array<{ key: number | string; value: Uint8Array }> {
  return fields.filter(field => field.number === number && field.wireType === 2 && field.payload)
    .map(field => mapEntry(field.payload!));
}

function routingConfigValue(bytes: Uint8Array | undefined): TemporalProto.api.deployment.v1.IRoutingConfig | undefined {
  if (!bytes?.length) return undefined;
  return temporal.api.deployment.v1.RoutingConfig.decode(bytes);
}

function routingRevision(bytes: Uint8Array | undefined): number {
  const config = routingConfigValue(bytes);
  if (!config) return 0;
  timestampMilliseconds(config.currentVersionChangedTime);
  timestampMilliseconds(config.rampingVersionChangedTime);
  timestampMilliseconds(config.rampingVersionPercentageChangedTime);
  return Number(config.revisionNumber ?? 0);
}

function workerDeploymentVersionIsDeleted(bytes: Uint8Array): boolean {
  const deleted = parseFields(bytes).find(field => field.number === 3 && field.wireType === 0)?.varint ?? 0n;
  return deleted !== 0n;
}

function replaceDeploymentEntry(
  deploymentDataBytes: Uint8Array | undefined,
  projection: WorkerDeploymentTaskQueueProjection,
): { data: Uint8Array; changed: boolean } {
  const fields = deploymentDataBytes ? parseFields(deploymentDataBytes) : [];
  const entries = mapEntries(fields, 4).filter(entry => typeof entry.key === 'string') as Array<{
    key: string;
    value: Uint8Array;
  }>;
  const previous = entries.find(entry => entry.key === projection.deploymentName)?.value;
  if (projection.removeDeployment) {
    const remaining = entries.filter(entry => entry.key !== projection.deploymentName);
    if (remaining.length === entries.length) return { data: deploymentDataBytes ?? new Uint8Array(), changed: false };
    return {
      data: concatProtoBytes(
        ...fields.filter(field => field.number !== 4).map(field => field.raw),
        ...remaining.map(entry => encodeProtoBytesField(4, encodeMapEntry(entry.key, entry.value))),
      ),
      changed: true,
    };
  }

  const workerFields = previous ? parseFields(previous) : [];
  if (!previous && !projection.routingConfig && !(projection.upsertBuildIds?.length ?? 0)) {
    return { data: deploymentDataBytes ?? new Uint8Array(), changed: false };
  }
  const existingRoutingConfig = fieldBytes(workerFields, 1);
  const incomingRoutingConfig = projection.routingConfig;
  const useIncomingRoutingConfig = Boolean(incomingRoutingConfig &&
    (!existingRoutingConfig || routingRevision(incomingRoutingConfig) > routingRevision(existingRoutingConfig)));
  const routingConfig = useIncomingRoutingConfig ? incomingRoutingConfig : existingRoutingConfig;
  const versions = mapEntries(workerFields, 2).filter(entry => typeof entry.key === 'string') as Array<{
    key: string;
    value: Uint8Array;
  }>;
  const versionMap = new Map(versions.map(entry => [entry.key, entry.value]));
  for (const buildId of projection.upsertBuildIds ?? []) {
    const existing = versionMap.get(buildId);
    if (!existing || workerDeploymentVersionIsDeleted(existing)) versionMap.set(buildId, new Uint8Array());
  }
  let removedVersion = false;
  for (const buildId of projection.forgetBuildIds ?? []) {
    if (versionMap.delete(buildId)) removedVersion = true;
  }
  if (removedVersion && versionMap.size === 0) {
    const remaining = entries.filter(entry => entry.key !== projection.deploymentName);
    return {
      data: concatProtoBytes(
        ...fields.filter(field => field.number !== 4).map(field => field.raw),
        ...remaining.map(entry => encodeProtoBytesField(4, encodeMapEntry(entry.key, entry.value))),
      ),
      changed: true,
    };
  }

  const nextWorkerFields = [
    ...workerFields.filter(field => field.number !== 1 && field.number !== 2).map(field => field.raw),
    ...(routingConfig ? [encodeProtoBytesField(1, routingConfig)] : []),
    ...[...versionMap.entries()].sort(([left], [right]) => compareStringsOrdinal(left, right))
      .map(([buildId, value]) => encodeProtoBytesField(2, encodeMapEntry(buildId, value))),
  ];
  const nextWorkerData = concatProtoBytes(...nextWorkerFields);
  const changed = !previous || !Buffer.from(previous).equals(Buffer.from(nextWorkerData));
  if (!changed) return { data: deploymentDataBytes ?? new Uint8Array(), changed: false };

  const nextEntries = entries.filter(entry => entry.key !== projection.deploymentName);
  nextEntries.push({ key: projection.deploymentName, value: nextWorkerData });
  nextEntries.sort((left, right) => compareStringsOrdinal(left.key, right.key));
  return {
    data: concatProtoBytes(
      ...fields.filter(field => field.number !== 4).map(field => field.raw),
      ...nextEntries.map(entry => encodeProtoBytesField(4, encodeMapEntry(entry.key, entry.value))),
    ),
    changed: true,
  };
}

function replaceDeploymentData(
  typeUserDataBytes: Uint8Array | undefined,
  projection: WorkerDeploymentTaskQueueProjection,
): { data: Uint8Array; changed: boolean } {
  const typeFields = typeUserDataBytes ? parseFields(typeUserDataBytes) : [];
  const deploymentData = fieldBytes(typeFields, 1);
  const nextDeploymentData = replaceDeploymentEntry(deploymentData, projection);
  if (!nextDeploymentData.changed) return { data: typeUserDataBytes ?? new Uint8Array(), changed: false };
  return {
    data: concatProtoBytes(
      ...typeFields.filter(field => field.number !== 1).map(field => field.raw),
      ...(nextDeploymentData.data.length ? [encodeProtoBytesField(1, nextDeploymentData.data)] : []),
    ),
    changed: true,
  };
}

function updateClock(bytes: Uint8Array | undefined): Uint8Array {
  const fields = bytes ? parseFields(bytes) : [];
  const previous = fields.find(field => field.number === 1 && field.wireType === 0)?.varint ?? 0n;
  const previousVersion = fields.find(field => field.number === 2 && field.wireType === 0)?.varint ?? 0n;
  const wallClock = BigInt(Date.now()) * 1_000_000n;
  const wallClockAdvanced = wallClock > previous;
  const next = wallClockAdvanced ? wallClock : previous;
  const version = wallClockAdvanced ? 0n : previousVersion + 1n;
  return concatProtoBytes(
    encodeProtoVarintField(1, next),
    ...(version === 0n ? [] : [encodeProtoVarintField(2, version)]),
    ...fields.filter(field => field.number !== 1 && field.number !== 2).map(field => field.raw),
  );
}

export function applyWorkerDeploymentTaskQueueProjection(
  currentData: Uint8Array | undefined,
  projection: WorkerDeploymentTaskQueueProjection,
): Uint8Array {
  if (!Number.isSafeInteger(projection.taskQueueType) || projection.taskQueueType < 0 ||
    !projection.deploymentName.trim()) {
    throw new TypeError('Worker Deployment task queue projection identity is invalid');
  }
  const fields = currentData ? parseFields(currentData) : [];
  const entries = mapEntries(fields, 3).filter(entry => typeof entry.key === 'number') as Array<{
    key: number;
    value: Uint8Array;
  }>;
  const previous = entries.find(entry => entry.key === projection.taskQueueType)?.value;
  const updated = replaceDeploymentData(previous, projection);
  if (!updated.changed) return currentData ?? new Uint8Array();

  const nextEntries = entries.filter(entry => entry.key !== projection.taskQueueType);
  if (updated.data.length) nextEntries.push({ key: projection.taskQueueType, value: updated.data });
  nextEntries.sort((left, right) => left.key - right.key);
  const existingClock = fieldBytes(fields, 1);
  return concatProtoBytes(
    ...fields.filter(field => field.number !== 1 && field.number !== 3).map(field => field.raw),
    encodeProtoBytesField(1, updateClock(existingClock)),
    ...nextEntries.map(entry => encodeProtoBytesField(3,
      concatProtoBytes(encodeProtoVarintField(1, BigInt(entry.key)), encodeProtoBytesField(2, entry.value)))),
  );
}

const minimumProtobufTimestampSeconds = -62_135_596_800n;
const maximumProtobufTimestampSeconds = 253_402_300_799n;

function timestampMilliseconds(value: unknown): number {
  if (value == null) return 0;
  if (typeof value !== 'object' || Array.isArray(value)) {
    throw new TypeError('Worker Deployment routing timestamp must be a protobuf Timestamp');
  }
  const timestamp = value as Record<string, unknown>;
  const secondsText = String(timestamp.seconds ?? 0);
  if (!/^-?\d+$/.test(secondsText)) {
    throw new TypeError('Worker Deployment routing timestamp seconds are invalid');
  }
  const seconds = BigInt(secondsText);
  const nanosText = String(timestamp.nanos ?? 0);
  if (!/^\d+$/.test(nanosText)) {
    throw new TypeError('Worker Deployment routing timestamp nanos are invalid');
  }
  const nanos = Number(nanosText);
  if (seconds < minimumProtobufTimestampSeconds || seconds > maximumProtobufTimestampSeconds ||
    !Number.isSafeInteger(nanos) || nanos > 999_999_999) {
    throw new TypeError('Worker Deployment routing timestamp is outside the protobuf Timestamp range');
  }
  return Number(seconds) * 1_000 + nanos / 1_000_000;
}

export function taskQueueDeploymentRoutingInfo(
  data: Uint8Array,
  taskQueueType: number,
): WorkerDeploymentTaskQueueRoutingInfo | undefined {
  const userDataFields = parseFields(data);
  const perType = mapEntries(userDataFields, 3)
    .filter(entry => entry.key === taskQueueType)
    .at(-1)?.value;
  if (!perType) return undefined;
  const perTypeFields = parseFields(perType);
  const deploymentData = fieldBytes(perTypeFields, 1);
  if (!deploymentData) return undefined;
  const deployments = mapEntries(parseFields(deploymentData), 4)
    .filter(entry => typeof entry.key === 'string') as Array<{ key: string; value: Uint8Array }>;
  if (!deployments.length) return undefined;

  const routing: WorkerDeploymentTaskQueueRoutingInfo = { current: [], ramping: [] };
  for (const deployment of deployments) {
    const workerDataFields = parseFields(deployment.value);
    const config = routingConfigValue(fieldBytes(workerDataFields, 1)) ?? {};
    const versions = new Set(mapEntries(workerDataFields, 2)
      .filter(entry => typeof entry.key === 'string' && !workerDeploymentVersionIsDeleted(entry.value))
      .map(entry => String(entry.key)));
    const currentBuildId = String(config.currentDeploymentVersion?.buildId ?? '');
    const currentChangedAt = timestampMilliseconds(config.currentVersionChangedTime);
    const rampingChangedAt = timestampMilliseconds(config.rampingVersionPercentageChangedTime);
    const configUpdateAt = Math.max(currentChangedAt,
      timestampMilliseconds(config.rampingVersionChangedTime), rampingChangedAt);
    if (!currentBuildId || versions.has(currentBuildId)) {
      routing.current.push({
        deploymentName: deployment.key,
        ...(currentBuildId ? { target: { deploymentName: deployment.key, buildId: currentBuildId } } : {}),
        changedAt: currentChangedAt,
        updateAt: configUpdateAt,
      });
    }

    const rampingBuildId = String(config.rampingDeploymentVersion?.buildId ?? '');
    const rampingPercentage = Math.max(0, Math.min(100, Number(config.rampingVersionPercentage ?? 0)));
    if (!rampingBuildId || versions.has(rampingBuildId)) {
      routing.ramping.push({
        deploymentName: deployment.key,
        ...(rampingBuildId ? { target: { deploymentName: deployment.key, buildId: rampingBuildId } } : {}),
        changedAt: rampingChangedAt,
        updateAt: configUpdateAt,
        percentage: rampingPercentage,
      });
    }
  }
  return routing;
}

export function decodeVersionedTaskQueueUserData(value: Uint8Array): { data: Uint8Array; version: number } {
  const fields = parseFields(value);
  const data = fieldBytes(fields, 1) ?? new Uint8Array();
  const version = fieldNumber(fields, 2);
  return { data, version };
}

export function taskQueueTypeUserData(data: Uint8Array, taskQueueType: number): Uint8Array | undefined {
  return mapEntries(parseFields(data), 3)
    .find(entry => entry.key === taskQueueType)?.value;
}
