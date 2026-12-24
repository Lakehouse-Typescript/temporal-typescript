import { status } from '@grpc/grpc-js';
import { RpcError } from '../transport/grpc.js';
import { connectionNominatedHeaderNames, isHopByHopHeader } from '../transport/http-headers.js';

export { connectionNominatedHeaderNames, isHopByHopHeader } from '../transport/http-headers.js';

/**
 * Header filtering for Nexus HTTP requests.
 *
 * Caller headers are copied into Nexus task headers (visible to the handling worker, possibly in
 * another namespace) and onto requests to external Nexus endpoints. Connection-level headers and
 * anything that carries the caller's credentials or the server's internal identity must never be
 * copied: doing so would hand the caller's bearer token or session cookie to a third party.
 */

const credentialHeaders = new Set([
  'authorization', 'cookie', 'set-cookie', 'www-authenticate', 'forwarded', 'x-real-ip',
  'x-amz-security-token', 'x-api-key',
]);

const credentialHeaderPrefixes = ['x-forwarded-', 'temporal-forwarded-principal-', 'proxy-'];

/** Removes fields scoped to the incoming hop before any of them are interpreted for a downstream request. */
export function stripConnectionNominatedHeaders(headers: Record<string, string>): Record<string, string> {
  const connectionOptions = connectionNominatedHeaderNames(Object.entries(headers));
  if (!connectionOptions.size) return headers;
  return Object.fromEntries(Object.entries(headers).filter(([name]) => !connectionOptions.has(name.toLowerCase())));
}

/**
 * True when a caller header may be copied onto a Nexus task or an outbound Nexus request:
 * neither a hop-by-hop header nor one that carries credentials or proxy-asserted identity.
 */
export function isForwardableNexusHeader(name: string, connectionNominatedHeaders?: ReadonlySet<string>): boolean {
  const lowerName = name.toLowerCase();
  if (isHopByHopHeader(lowerName) || credentialHeaders.has(lowerName) ||
    connectionNominatedHeaders?.has(lowerName)) return false;
  return !credentialHeaderPrefixes.some(prefix => lowerName.startsWith(prefix));
}

/** Header names the server sets on Nexus requests itself; the same as Temporal's `component.nexusoperations.disallowedHeaders`. */
const serverNexusHeaders = new Set([
  'request-timeout', 'xdc-redirection', 'xdc-redirection-api', 'caller-name', 'caller-type', 'call-initiation',
]);

const maximumNexusHeaderBytes = 4_096;

/** Checks the headers of a request to start a Nexus operation, from a workflow or a client, as Temporal does. */
export function validateNexusOperationHeader(header: Record<string, string> | null | undefined, field: string): void {
  let bytes = 0;
  for (const [name, value] of Object.entries(header ?? {})) {
    if (serverNexusHeaders.has(name.toLowerCase())) {
      throw new RpcError(status.INVALID_ARGUMENT, `${field} contains a disallowed header key: "${name}"`);
    }
    bytes += Buffer.byteLength(name) + Buffer.byteLength(value);
  }
  if (bytes > maximumNexusHeaderBytes) throw new RpcError(status.INVALID_ARGUMENT, `${field} exceeds size limit`);
}
