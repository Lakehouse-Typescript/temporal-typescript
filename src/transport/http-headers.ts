const hopByHopHeaders = new Set([
  'connection', 'keep-alive', 'proxy-authenticate', 'proxy-authorization', 'proxy-connection', 'te', 'trailer',
  'transfer-encoding', 'upgrade', 'http2-settings', 'host', 'content-length',
]);

/** True for headers that describe one HTTP connection and must not be forwarded to another. */
export function isHopByHopHeader(name: string): boolean {
  return hopByHopHeaders.has(name.toLowerCase());
}

/** Names listed by Connection are scoped to the current connection and must not be forwarded. */
export function connectionNominatedHeaderNames(headers: Iterable<readonly [string, string]>): ReadonlySet<string> {
  const names = new Set<string>();
  for (const [name, value] of headers) {
    if (name.toLowerCase() !== 'connection') continue;
    for (const option of value.split(',')) {
      const normalized = option.trim().toLowerCase();
      if (normalized) names.add(normalized);
    }
  }
  return names;
}
