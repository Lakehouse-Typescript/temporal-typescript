import { isIP } from 'node:net';

function isLoopbackIpv4(host: string): boolean {
  return isIP(host) === 4 && host.split('.', 1)[0] === '127';
}

/** Recognizes localhost and valid loopback IP literals without trusting DNS hostnames that resemble IPs. */
export function isLoopbackHost(host: string): boolean {
  const normalized = host.trim().toLowerCase().replace(/^\[(.*)\]$/, '$1');
  if (normalized === 'localhost' || normalized === '::1' || isLoopbackIpv4(normalized)) return true;
  const mappedIpv4 = /^::ffff:(\d{1,3}(?:\.\d{1,3}){3})$/.exec(normalized)?.[1];
  return mappedIpv4 !== undefined && isLoopbackIpv4(mappedIpv4);
}
