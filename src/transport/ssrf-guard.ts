import { lookup as dnsLookup } from 'node:dns/promises';
import { isIP } from 'node:net';

export interface ResolvedAddress {
  address: string;
  family: number;
}

export interface PublicDestinationOptions {
  /**
   * IP literals the operator allow-listed exactly (for example `10.0.0.5` from a `10.0.0.5:8443` callback rule).
   * Only these may be private, loopback, or link-local. Wildcard and hostname rules never unlock them.
   */
  allowedExactIps?: Iterable<string>;
  /**
   * Hosts (IP literals or hostnames) the operator named exactly. A destination whose host is one of these is not
   * checked, because the operator chose it explicitly; see `exactHostAllowList`.
   */
  allowedExactHosts?: Iterable<string>;
  /** DNS resolver; defaults to the system resolver returning every address. */
  lookup?: (hostname: string) => Promise<ResolvedAddress[]>;
}

export class NonPublicDestinationError extends Error {
  /** True when the destination could not be checked (DNS failure) rather than being found non-public. */
  readonly transient: boolean;

  constructor(message: string, options: { transient?: boolean } = {}) {
    super(message);
    this.name = 'NonPublicDestinationError';
    this.transient = options.transient ?? false;
  }
}

function parseIPv4(address: string): number[] | undefined {
  if (isIP(address) !== 4) return undefined;
  return address.split('.').map(Number);
}

function parseIPv6(address: string): number[] | undefined {
  let text = address.toLowerCase();
  const zone = text.indexOf('%');
  if (zone >= 0) text = text.slice(0, zone);
  if (isIP(text) !== 6) return undefined;
  const embedded = /(\d+\.\d+\.\d+\.\d+)$/.exec(text);
  if (embedded) {
    const octets = parseIPv4(embedded[1]!);
    if (!octets) return undefined;
    text = `${text.slice(0, embedded.index)}${((octets[0]! << 8) | octets[1]!).toString(16)}:` +
      `${((octets[2]! << 8) | octets[3]!).toString(16)}`;
  }
  const doubleColon = text.indexOf('::');
  let groups: string[];
  if (doubleColon >= 0) {
    const head = text.slice(0, doubleColon).split(':').filter(Boolean);
    const tail = text.slice(doubleColon + 2).split(':').filter(Boolean);
    groups = [...head, ...Array.from({ length: 8 - head.length - tail.length }, () => '0'), ...tail];
  } else {
    groups = text.split(':');
  }
  if (groups.length !== 8) return undefined;
  return groups.map(group => Number.parseInt(group, 16));
}

// Mirror IANA's allocated global-unicast prefixes; unlisted space inside 2000::/3 is reserved.
const ianaGlobalUnicastPrefixes: ReadonlyArray<{ groups: number[]; prefixLength: number }> = ([
  ['2001::', 23], ['2001:200::', 23], ['2001:400::', 23], ['2001:600::', 23], ['2001:800::', 22],
  ['2001:c00::', 23], ['2001:e00::', 23], ['2001:1200::', 23], ['2001:1400::', 22], ['2001:1800::', 23],
  ['2001:1a00::', 23], ['2001:1c00::', 22], ['2001:2000::', 19], ['2001:4000::', 23], ['2001:4200::', 23],
  ['2001:4400::', 23], ['2001:4600::', 23], ['2001:4800::', 23], ['2001:4a00::', 23], ['2001:4c00::', 23],
  ['2001:5000::', 20], ['2001:8000::', 19], ['2001:a000::', 20], ['2001:b000::', 20], ['2002::', 16],
  ['2003::', 18], ['2400::', 12], ['2410::', 12], ['2600::', 12], ['2610::', 23], ['2620::', 23],
  ['2630::', 12], ['2800::', 12], ['2a00::', 12], ['2a10::', 12], ['2c00::', 12],
] as const).map(([prefix, prefixLength]) => ({ groups: parseIPv6(prefix)!, prefixLength }));

function matchesIPv6Prefix(groups: number[], prefix: number[], prefixLength: number): boolean {
  const fullGroups = Math.floor(prefixLength / 16);
  for (let index = 0; index < fullGroups; index += 1) {
    if (groups[index] !== prefix[index]) return false;
  }
  const remainingBits = prefixLength % 16;
  if (remainingBits === 0) return true;
  const mask = (0xffff << (16 - remainingBits)) & 0xffff;
  return (groups[fullGroups]! & mask) === (prefix[fullGroups]! & mask);
}

function ipv4IsNonPublic([a, b, c, d]: number[]): boolean {
  // IANA marks these protocol service prefixes as globally reachable.
  if (a === 192 && ((b === 31 && c === 196) || (b === 52 && c === 193) || (b === 175 && c === 48))) return false;
  return a === 0 || // "this" network
    a === 10 || // private
    (a === 100 && b! >= 64 && b! <= 127) || // carrier-grade NAT
    a === 127 || // loopback
    (a === 169 && b === 254) || // link-local, including cloud metadata 169.254.169.254
    (a === 172 && b! >= 16 && b! <= 31) || // private
    (a === 192 && b === 0 && c === 0 && d !== 9 && d !== 10) || // IETF protocol assignments, except public anycast
    (a === 192 && b === 0 && c === 2) || // TEST-NET-1
    (a === 192 && b === 88 && c === 99) || // 6to4 relay anycast
    (a === 192 && b === 168) || // private
    (a === 198 && (b === 18 || b === 19)) || // benchmarking
    (a === 198 && b === 51 && c === 100) || // TEST-NET-2
    (a === 203 && b === 0 && c === 113) || // TEST-NET-3
    a! >= 224; // multicast, reserved, broadcast
}

function embeddedIPv4(groups: number[]): number[] {
  const high = groups[6]!;
  const low = groups[7]!;
  return [high >> 8, high & 0xff, low >> 8, low & 0xff];
}

function isGloballyReachable2001Allocation(groups: number[]): boolean {
  const second = groups[1]!;
  if (second === 1) {
    return groups[2] === 0 && groups[3] === 0 && groups[4] === 0 && groups[5] === 0 && groups[6] === 0 &&
      (groups[7] === 1 || groups[7] === 2 || groups[7] === 3);
  }
  if (second === 3) return true; // AMT
  if (second === 4 && groups[2] === 0x0112) return true; // AS112-v6
  // ORCHIDv2 and Drone Remote ID each use their registered /28.
  const secondPrefix = second & 0xfff0;
  return secondPrefix === 0x0020 || secondPrefix === 0x0030;
}

/** True for loopback, private, link-local, metadata, multicast, documentation, and other non-routable ranges. */
export function isNonPublicAddress(address: string): boolean {
  const ipv4 = parseIPv4(address);
  if (ipv4) return ipv4IsNonPublic(ipv4);
  const groups = parseIPv6(address.replace(/^\[(.*)\]$/, '$1'));
  if (!groups) return true;
  const [first, second] = groups as [number, number];
  if (groups.every(group => group === 0)) return true; // unspecified ::
  if (groups.slice(0, 7).every(group => group === 0) && groups[7] === 1) return true; // loopback ::1
  const prefixZero = groups.slice(0, 5).every(group => group === 0);
  if (prefixZero && groups[5] === 0xffff) return ipv4IsNonPublic(embeddedIPv4(groups)); // IPv4-mapped
  if (prefixZero && groups[5] === 0) return true; // deprecated IPv4-compatible ::/96
  if (first === 0x64 && second === 0xff9b && groups[2] === 1) return true; // local-use NAT64, 64:ff9b:1::/48
  if (first === 0x64 && second === 0xff9b && groups.slice(2, 6).every(group => group === 0)) {
    return ipv4IsNonPublic(embeddedIPv4(groups)); // NAT64
  }
  if (first === 0x2002) return ipv4IsNonPublic([second >> 8, second & 0xff, groups[2]! >> 8, groups[2]! & 0xff]);
  if (first === 0x0100 && groups.slice(1, 4).every(group => group === 0)) return true; // discard-only
  if (first === 0x0100 && second === 0 && groups[2] === 0 && groups[3] === 1) return true; // dummy prefix
  if (first === 0x2620 && second === 0x004f && groups[2] === 0x8000) return false; // AS112-v6
  if (first === 0x2001 && second <= 0x01ff && !isGloballyReachable2001Allocation(groups)) return true;
  if (first === 0x2001 && second === 0x0db8) return true; // documentation
  if (first === 0x3fff && (second & 0xf000) === 0) return true; // documentation
  if (first === 0x5f00) return true; // Segment Routing SIDs
  if ((first & 0xfe00) === 0xfc00) return true; // unique local
  if ((first & 0xffc0) === 0xfe80 || (first & 0xffc0) === 0xfec0) return true; // link-local, site-local
  if ((first & 0xff00) === 0xff00) return true; // multicast
  return !ianaGlobalUnicastPrefixes.some(({ groups: prefix, prefixLength }) =>
    matchesIPv6Prefix(groups, prefix, prefixLength));
}

function normalizeIp(address: string): string {
  const unbracketed = address.trim().replace(/^\[(.*)\]$/, '$1').toLowerCase();
  const groups = isIP(unbracketed) === 6 ? parseIPv6(unbracketed) : undefined;
  return groups ? groups.map(group => group.toString(16)).join(':') : unbracketed;
}

/** Splits an allow-list pattern such as `10.0.0.5:8443`, `[fd00::1]:*` or `https://host/x` into its host part. */
function patternHost(rawPattern: string): string {
  const pattern = rawPattern.trim().replace(/^[a-z][a-z0-9+.-]*:\/\//i, '').split('/')[0] ?? '';
  if (pattern.startsWith('[')) {
    const close = pattern.indexOf(']');
    return close > 0 ? pattern.slice(1, close) : pattern.slice(1);
  }
  if (isIP(pattern) !== 0) return pattern;
  return /:(\d+|\*)$/.test(pattern) ? pattern.slice(0, pattern.lastIndexOf(':')) : pattern;
}

/**
 * Extracts exact IP literals from callback allow-list patterns such as `10.0.0.5:8443`, `10.0.0.5:*` or
 * `[fd00::1]:443`. Patterns whose host part has a wildcard, or is a hostname, are ignored.
 */
export function exactIpAllowList(patterns: Iterable<string>): Set<string> {
  const allowed = new Set<string>();
  for (const host of exactHostAllowList(patterns)) {
    if (isIP(host) !== 0) allowed.add(host);
  }
  return allowed;
}

/**
 * Hosts an operator named exactly in allow-list patterns: IP literals (normalized) and lower-case hostnames, with
 * any port. A pattern whose host part contains a wildcard (`*`, `*.example.com`, `10.0.*.*`) names no host.
 */
export function exactHostAllowList(patterns: Iterable<string>): Set<string> {
  const allowed = new Set<string>();
  for (const rawPattern of patterns) {
    const host = patternHost(rawPattern);
    if (!host || host.includes('*')) continue;
    allowed.add(isIP(host) !== 0 ? normalizeIp(host) : host.toLowerCase());
  }
  return allowed;
}

/**
 * Synchronous check for a URL host that is an IP literal: true when the address is non-public and the operator did
 * not name it exactly. Hostnames return false; they are checked when resolved, by `assertPublicDestination`.
 */
export function isDisallowedIpLiteral(hostname: string, allowedExactHosts: Iterable<string>): boolean {
  const host = hostname.replace(/^\[(.*)\]$/, '$1');
  if (isIP(host) === 0 || !isNonPublicAddress(host)) return false;
  const normalized = normalizeIp(host);
  for (const allowed of allowedExactHosts) {
    if (isIP(allowed.replace(/^\[(.*)\]$/, '$1')) !== 0 && normalizeIp(allowed) === normalized) return false;
  }
  return true;
}

async function systemLookup(hostname: string): Promise<ResolvedAddress[]> {
  return dnsLookup(hostname, { all: true, verbatim: true });
}

/**
 * Rejects outbound destinations that resolve to non-public addresses (SSRF guard). Every resolved address must
 * be public unless it is an exact, operator-allow-listed IP. Callers should invoke it immediately before each
 * outbound request, since DNS answers can change between validation and delivery.
 */
export async function assertPublicDestination(url: string | URL, options: PublicDestinationOptions = {}): Promise<void> {
  let target: URL;
  try {
    target = typeof url === 'string' ? new URL(url) : url;
  } catch {
    throw new NonPublicDestinationError('Destination URL is invalid');
  }
  if (target.protocol !== 'http:' && target.protocol !== 'https:') {
    throw new NonPublicDestinationError(`Destination protocol ${target.protocol} is not allowed`);
  }
  const allowed = new Set([...(options.allowedExactIps ?? [])].map(normalizeIp));
  const hostname = target.hostname.replace(/^\[(.*)\]$/, '$1');
  if (!hostname) throw new NonPublicDestinationError('Destination URL has no host');
  const exactHosts = new Set([...(options.allowedExactHosts ?? [])].map(host =>
    isIP(host.replace(/^\[(.*)\]$/, '$1')) !== 0 ? normalizeIp(host) : host.toLowerCase()));
  if (exactHosts.has(isIP(hostname) !== 0 ? normalizeIp(hostname) : hostname.toLowerCase())) return;
  let addresses: ResolvedAddress[];
  if (isIP(hostname) !== 0) {
    addresses = [{ address: hostname, family: isIP(hostname) }];
  } else {
    try {
      addresses = await (options.lookup ?? systemLookup)(hostname);
    } catch (error) {
      throw new NonPublicDestinationError(`Destination host ${hostname} could not be resolved: ${
        error instanceof Error ? error.message : String(error)}`, { transient: true });
    }
    if (addresses.length === 0) throw new NonPublicDestinationError(`Destination host ${hostname} has no addresses`);
  }
  for (const { address } of addresses) {
    if (!isNonPublicAddress(address)) continue;
    if (isIP(hostname) !== 0 && allowed.has(normalizeIp(address))) continue;
    throw new NonPublicDestinationError(
      `Destination host ${hostname} resolves to non-public address ${address}, which is not allow-listed`);
  }
}
