import { createRequire } from 'node:module';
import { status, type Metadata } from '@grpc/grpc-js';
import { temporalProtoRoot } from './temporal-proto.js';

interface SemverModule {
  valid(version: string, options?: { loose?: boolean }): string | null;
  validRange(range: string, options?: { loose?: boolean }): string | null;
  satisfies(version: string, range: string, options?: { loose?: boolean; includePrerelease?: boolean }): boolean;
}

const semver = createRequire(import.meta.url)('semver') as SemverModule;

export const temporalServerVersion = '1.33.0';

export const supportedTemporalClients: Readonly<Record<string, string>> = Object.freeze({
  'temporal-go': '<2.0.0',
  'temporal-java': '<2.0.0',
  'temporal-php': '<2.0.0',
  'temporal-typescript': '<2.0.0',
  'temporal-cli': '<2.0.0',
  'temporal-server': '<2.0.0',
  'temporal-ui': '<3.0.0',
  'Nexus-go-sdk': '<2.0.0',
});

export interface TemporalClientCompatibilityError {
  code: number;
  message: string;
  protoDetails: Array<{ typeUrl: string; value: Uint8Array }>;
}

function metadataValue(metadata: Metadata, key: string): string {
  const value = metadata.get(key)[0];
  if (typeof value === 'string') return value;
  return value instanceof Buffer ? value.toString('utf8') : '';
}

function invalidSemanticVersion(value: string): boolean {
  return !/^(0|[1-9]\d*)\.(0|[1-9]\d*)\.(0|[1-9]\d*)(?:-[0-9A-Za-z.-]+)?(?:\+[0-9A-Za-z.-]+)?$/.test(value) ||
    semver.valid(value) === null;
}

function invalidArgument(message: string): TemporalClientCompatibilityError {
  return { code: status.INVALID_ARGUMENT, message, protoDetails: [] };
}

function failedPrecondition(
  message: string,
  typeUrl: string,
  value: Uint8Array,
): TemporalClientCompatibilityError {
  return { code: status.FAILED_PRECONDITION, message, protoDetails: [{ typeUrl, value }] };
}

export function temporalClientCompatibilityError(
  metadata: Metadata,
  checkServerRangeWithoutClientIdentity = false,
): TemporalClientCompatibilityError | undefined {
  const clientName = metadataValue(metadata, 'client-name');
  const clientVersion = metadataValue(metadata, 'client-version');
  const supportedClientRange = supportedTemporalClients[clientName];

  if ((!clientName || !clientVersion) && !checkServerRangeWithoutClientIdentity) return undefined;

  if (clientName && clientVersion && supportedClientRange) {
    if (invalidSemanticVersion(clientVersion)) {
      return invalidArgument(`Unable to parse client version: Invalid semantic version: ${clientVersion}`);
    }
    if (!semver.satisfies(clientVersion, supportedClientRange, { includePrerelease: true })) {
      const value = temporalProtoRoot.temporal.api.errordetails.v1.ClientVersionNotSupportedFailure.encode({
        clientVersion,
        clientName,
        supportedVersions: supportedClientRange,
      }).finish();
      return failedPrecondition(
        `Client version ${clientVersion} is not supported. Server supports ${clientName} versions: ${supportedClientRange}`,
        'type.googleapis.com/temporal.api.errordetails.v1.ClientVersionNotSupportedFailure',
        value,
      );
    }
  }

  const supportedServerVersions = metadataValue(metadata, 'supported-server-versions');
  if (supportedServerVersions) {
    const parsedRange = semver.validRange(supportedServerVersions);
    if (!parsedRange) {
      return invalidArgument(`Unable to parse supported server versions: Invalid semantic version range: ${supportedServerVersions}`);
    }
    if (!semver.satisfies(temporalServerVersion, parsedRange, { includePrerelease: true })) {
      const value = temporalProtoRoot.temporal.api.errordetails.v1.ServerVersionNotSupportedFailure.encode({
        serverVersion: temporalServerVersion,
        clientSupportedServerVersions: supportedServerVersions,
      }).finish();
      return failedPrecondition(
        `Server version ${temporalServerVersion} is not supported. Client supports server versions: ${supportedServerVersions}`,
        'type.googleapis.com/temporal.api.errordetails.v1.ServerVersionNotSupportedFailure',
        value,
      );
    }
  }

  return undefined;
}
