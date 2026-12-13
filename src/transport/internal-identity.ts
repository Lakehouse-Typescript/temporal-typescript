import type { PeerCertificate } from 'node:tls';
import {
  Metadata,
  ServerInterceptingCall,
  status,
  type ServerInterceptor,
} from '@grpc/grpc-js';

/** Shape of grpc-js's per-call auth context (not re-exported from the package root). */
export interface PeerAuthContext {
  transportSecurityType?: string;
  sslPeerCertificate?: PeerCertificate;
}

export interface CertificateIdentity {
  dnsNames: string[];
  uris: string[];
  commonNames: string[];
}

export interface IdentityRejection {
  code: status;
  message: string;
}

/**
 * Parses Node's `subjectaltname` rendering, e.g. `DNS:a.example, URI:spiffe://td/ns/x, IP Address:10.0.0.1`.
 * Node quotes values containing separators as JSON strings, which are decoded here.
 */
export function parseSubjectAltName(value: string | undefined): Array<{ type: string; value: string }> {
  const entries: Array<{ type: string; value: string }> = [];
  if (!value) return entries;
  let index = 0;
  while (index < value.length) {
    while (index < value.length && (value[index] === ' ' || value[index] === ',')) index += 1;
    const colon = value.indexOf(':', index);
    if (colon < 0) break;
    const type = value.slice(index, colon).trim();
    index = colon + 1;
    let item: string;
    if (value[index] === '"') {
      let end = index + 1;
      while (end < value.length && value[end] !== '"') end += value[end] === '\\' ? 2 : 1;
      try {
        item = JSON.parse(value.slice(index, end + 1)) as string;
      } catch {
        item = value.slice(index + 1, end);
      }
      index = end + 1;
    } else {
      const separator = value.indexOf(', ', index);
      const end = separator < 0 ? value.length : separator;
      item = value.slice(index, end);
      index = end;
    }
    entries.push({ type, value: item });
  }
  return entries;
}

export function certificateIdentity(certificate: PeerCertificate): CertificateIdentity {
  const alternativeNames = parseSubjectAltName(certificate.subjectaltname);
  const commonName = (certificate.subject as { CN?: string | string[] } | undefined)?.CN;
  return {
    dnsNames: alternativeNames.filter(entry => entry.type === 'DNS').map(entry => entry.value),
    uris: alternativeNames.filter(entry => entry.type === 'URI').map(entry => entry.value),
    commonNames: commonName === undefined ? [] : Array.isArray(commonName) ? commonName : [commonName],
  };
}

function dnsNameMatches(pattern: string, name: string): boolean {
  const expected = pattern.toLowerCase();
  const actual = name.toLowerCase().replace(/\.$/, '');
  if (!expected.startsWith('*.')) return actual === expected;
  const suffix = expected.slice(1);
  if (!actual.endsWith(suffix)) return false;
  const label = actual.slice(0, actual.length - suffix.length);
  return label.length > 0 && !label.includes('.') && !label.includes('*');
}

/**
 * Matches allow-list entries against a certificate: entries containing `://` match URI SANs exactly
 * (for example SPIFFE IDs); other entries match DNS SANs (case-insensitive, `*.` wildcards cover one label)
 * or the subject common name exactly.
 */
export function certificateIdentityAllowed(identity: CertificateIdentity, allowedNames: readonly string[]): boolean {
  for (const rawEntry of allowedNames) {
    const entry = rawEntry.trim();
    if (!entry) continue;
    if (entry.includes('://')) {
      if (identity.uris.includes(entry)) return true;
      continue;
    }
    if (identity.dnsNames.some(name => dnsNameMatches(entry, name))) return true;
    if (!entry.startsWith('*.') && identity.commonNames.some(name => name.toLowerCase() === entry.toLowerCase())) {
      return true;
    }
  }
  return false;
}

export function verifyInternalPeerIdentity(
  authContext: PeerAuthContext | null | undefined,
  allowedNames: readonly string[],
): IdentityRejection | undefined {
  const certificate = authContext?.sslPeerCertificate;
  if (!certificate || authContext?.transportSecurityType !== 'ssl') {
    return { code: status.UNAUTHENTICATED, message: 'Internal services require a verified client certificate' };
  }
  if (!certificateIdentityAllowed(certificateIdentity(certificate), allowedNames)) {
    return { code: status.PERMISSION_DENIED, message: 'Client certificate identity is not allowed to call internal services' };
  }
  return undefined;
}

/**
 * Rejects calls whose verified client certificate does not carry an allow-listed identity. Place it after the
 * metrics interceptor so rejected calls are still recorded.
 */
export function internalIdentityInterceptor(allowedNames: readonly string[]): ServerInterceptor {
  const names = [...allowedNames];
  return (_methodDescriptor, call) => new ServerInterceptingCall(call, {
    start: next => next({
      onReceiveMetadata: (metadata, forward) => {
        const rejection = verifyInternalPeerIdentity(call.getAuthContext(), names);
        if (rejection) {
          call.sendStatus({ code: rejection.code, details: rejection.message, metadata: new Metadata() });
          return;
        }
        forward(metadata);
      },
    }),
  });
}
