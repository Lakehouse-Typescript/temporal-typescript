import { lookup as dnsLookup, type LookupAddress, type LookupOptions } from 'node:dns';
import { request as httpRequest, type IncomingMessage } from 'node:http';
import { request as httpsRequest } from 'node:https';
import { isIP } from 'node:net';
import { Readable } from 'node:stream';
import { connectionNominatedHeaderNames, isHopByHopHeader } from './http-headers.js';
import {
  exactHostAllowList,
  isNonPublicAddress,
  NonPublicDestinationError,
  type PublicDestinationOptions,
  type ResolvedAddress,
} from './ssrf-guard.js';

export interface PublicDestinationRequest {
  method: string;
  headers: Headers;
  body?: Uint8Array;
  signal?: AbortSignal;
}

type LookupCallback = (error: NodeJS.ErrnoException | null, address: string | LookupAddress[], family?: number) => void;

/**
 * Sends an HTTP(S) request to a caller-chosen URL and refuses non-public destinations at connection time.
 *
 * A pre-request DNS check does not pin the later connection to the same address. This helper checks every result from
 * the socket's own DNS lookup, so the address used for the connection is checked. Hosts the operator
 * named exactly (`allowedExactHosts`) are not checked. Redirects are not followed; a 3xx response is returned as is.
 *
 * Resolves to a standard `Response`; rejects with `NonPublicDestinationError` when the destination is refused.
 */
export async function fetchPublicDestination(
  url: string | URL,
  init: PublicDestinationRequest,
  options: PublicDestinationOptions = {},
): Promise<Response> {
  const target = typeof url === 'string' ? new URL(url) : url;
  if (target.protocol !== 'http:' && target.protocol !== 'https:') {
    throw new NonPublicDestinationError(`Destination protocol ${target.protocol} is not allowed`);
  }
  if (target.username || target.password) {
    throw new NonPublicDestinationError('Destination URL must not include credentials');
  }
  const hostname = target.hostname.replace(/^\[(.*)\]$/, '$1');
  const exactHosts = exactHostAllowList(options.allowedExactHosts ?? []);
  const normalizedHostname = normalizedHost(hostname);
  const exactIps = new Set([...(options.allowedExactIps ?? [])].map(normalizedHost));
  const checked = !exactHosts.has(normalizedHostname) &&
    !(isIP(hostname) !== 0 && exactIps.has(normalizedHostname));
  if (checked && isIP(hostname) !== 0 && isNonPublicAddress(hostname)) {
    throw new NonPublicDestinationError(`Destination host ${hostname} is a non-public address, which is not allow-listed`);
  }

  const headers: Record<string, string[]> = {};
  const connectionOptions = connectionNominatedHeaderNames(init.headers.entries());
  init.headers.forEach((value, name) => {
    if (isHopByHopHeader(name) || connectionOptions.has(name.toLowerCase())) return;
    (headers[name] ??= []).push(value);
  });
  if (init.body !== undefined) headers['content-length'] = [String(init.body.byteLength)];
  const send = target.protocol === 'https:' ? httpsRequest : httpRequest;

  return new Promise<Response>((resolve, reject) => {
    const request = send(target, {
      method: init.method,
      headers,
      // A pooled socket may have been opened under a different request's destination policy.
      agent: false,
      ...(init.signal ? { signal: init.signal } : {}),
      ...(checked ? { lookup: guardedLookup(options.lookup) } : {}),
    }, (incoming: IncomingMessage) => {
      try {
        resolve(toResponse(incoming));
      } catch (error) {
        incoming.destroy();
        reject(error);
      }
    });
    request.once('error', reject);
    // Start the headers in Latin-1 before Node applies its content-disposition conversion.
    if (init.body !== undefined && headers['content-disposition']?.some(value => /[\u0080-\uFFFF]/.test(value))) {
      request.write('', 'latin1');
    }
    request.end(init.body ? Buffer.from(init.body.buffer, init.body.byteOffset, init.body.byteLength) : undefined);
  });
}

/** The host in the form `exactHostAllowList` produces: normalized IP literals, lower-case hostnames. */
function normalizedHost(hostname: string): string {
  return [...exactHostAllowList([isIP(hostname) === 6 ? `[${hostname}]` : hostname])][0] ?? hostname.toLowerCase();
}

/** A `lookup` for `http.request` that fails the connection when any resolved address is non-public. */
function guardedLookup(resolver: PublicDestinationOptions['lookup']) {
  return (hostname: string, lookupOptions: LookupOptions, callback: LookupCallback): void => {
    const resolved: Promise<ResolvedAddress[]> = resolver
      ? resolver(hostname)
      : new Promise((resolveAddresses, rejectAddresses) => {
        dnsLookup(hostname, { ...lookupOptions, all: true }, (error, addresses) => {
          if (error) rejectAddresses(error);
          else resolveAddresses(addresses);
        });
      });
    resolved.then(addresses => {
      if (addresses.length === 0) {
        callback(new NonPublicDestinationError(`Destination host ${hostname} has no addresses`, { transient: true }), []);
        return;
      }
      const refused = addresses.find(({ address }) => isNonPublicAddress(address));
      if (refused) {
        callback(new NonPublicDestinationError(
          `Destination host ${hostname} resolves to non-public address ${refused.address}, which is not allow-listed`), []);
        return;
      }
      if (lookupOptions.all) callback(null, addresses.map(({ address, family }) => ({ address, family })));
      else callback(null, addresses[0]!.address, addresses[0]!.family);
    }, (error: NodeJS.ErrnoException) => callback(error, []));
  };
}

function toResponse(incoming: IncomingMessage): Response {
  const headers = new Headers();
  for (const [name, value] of Object.entries(incoming.headers)) {
    if (Array.isArray(value)) for (const item of value) headers.append(name, item);
    else if (value !== undefined) headers.set(name, value);
  }
  const status = incoming.statusCode ?? 0;
  const nullBody = status === 204 || status === 205 || status === 304;
  if (nullBody) incoming.resume();
  return new Response(nullBody ? null : Readable.toWeb(incoming) as ReadableStream<Uint8Array>, { status, headers });
}
