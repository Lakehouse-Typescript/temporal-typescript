import { lstatSync, realpathSync } from 'node:fs';
import { basename, dirname, isAbsolute, relative, resolve, sep } from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';

export type ArchivalUri =
  | { kind: 'file'; directory: string }
  | { kind: 's3'; bucket: string; prefix: string }
  | { kind: 'gs'; bucket: string; prefix: string }
  | { kind: 'custom'; scheme: string; uri: URL };

export function defaultArchivalUri(environmentVariable: string): string {
  const directory = process.env[environmentVariable]?.trim();
  return directory ? pathToFileURL(resolve(directory)).toString() : '';
}

export function parseArchivalUri(uri: string): ArchivalUri {
  const value = uri.trim();
  if (!value) throw new Error('Archival URI must not be empty');
  if (!/^[a-z][a-z\d+.-]*:/i.test(value)) return { kind: 'file', directory: resolve(value) };
  let parsed: URL;
  try {
    parsed = new URL(value);
  } catch {
    throw new Error('Archival URI is invalid');
  }
  if (parsed.protocol === 'file:') {
    if ((parsed.hostname && parsed.hostname !== 'localhost') || parsed.search || parsed.hash) {
      throw new Error('File archival URIs must use a local path without a query or fragment');
    }
    return { kind: 'file', directory: resolve(fileURLToPath(parsed)) };
  }
  if (parsed.protocol === 's3:' || parsed.protocol === 'gs:') {
    if (!parsed.hostname || parsed.port || parsed.username || parsed.password || parsed.search || parsed.hash) {
      throw new Error(`${parsed.protocol.slice(0, -1)} archival URIs must contain a bucket and optional prefix without credentials, port, query, or fragment`);
    }
    let prefix: string;
    try {
      prefix = parsed.pathname.split('/').filter(Boolean).map(segment => decodeURIComponent(segment)).join('/');
    } catch {
      throw new Error('S3 archival URI prefix contains invalid escaping');
    }
    return { kind: parsed.protocol.slice(0, -1) as 's3' | 'gs', bucket: parsed.hostname, prefix };
  }
  return { kind: 'custom', scheme: parsed.protocol.slice(0, -1).toLowerCase(), uri: parsed };
}

export function validateArchivalUri(uri: string, required: boolean): string {
  const value = uri.trim();
  if (!value) {
    if (required) throw new Error('An archival URI is required when archival is enabled');
    return '';
  }
  parseArchivalUri(value);
  return value;
}

/**
 * Throws unless the operator allows namespaces to archive to `uri`.
 *
 * Archival writes and reads run with the server's own filesystem access and cloud credentials, so
 * a namespace administrator must not be able to choose an arbitrary destination. Allowed
 * destinations are the operator's default archival directories
 * (`TEMPORAL_HISTORY_ARCHIVAL_DIRECTORY`, `TEMPORAL_VISIBILITY_ARCHIVAL_DIRECTORY`) plus the
 * comma-separated URI prefixes in `TEMPORAL_ARCHIVAL_ALLOWED_URIS` (for example
 * `file:///var/lib/temporal/archive,s3://archive-bucket/temporal`). `*` allows any destination.
 * Custom schemes are served by storage providers the operator registered, so they are allowed.
 */
export function assertArchivalUriAllowed(uri: string, environment: NodeJS.ProcessEnv = process.env): void {
  const value = uri.trim();
  if (!value) return;
  const target = parseArchivalUri(value);
  if (target.kind === 'custom') return;
  const configured = (environment.TEMPORAL_ARCHIVAL_ALLOWED_URIS ?? '').split(',').map(entry => entry.trim()).filter(Boolean);
  if (configured.includes('*')) return;
  const allowed = [
    ...configured,
    environment.TEMPORAL_HISTORY_ARCHIVAL_DIRECTORY?.trim(),
    environment.TEMPORAL_VISIBILITY_ARCHIVAL_DIRECTORY?.trim(),
  ].filter((entry): entry is string => Boolean(entry));
  if (allowed.some(entry => archivalUriWithin(target, parseArchivalUri(entry)))) return;
  throw new Error('Archival URI is not an allowed archival destination; an operator can allow it with ' +
    'TEMPORAL_ARCHIVAL_ALLOWED_URIS');
}

function archivalUriWithin(target: ArchivalUri, allowed: ArchivalUri): boolean {
  if (target.kind === 'file' && allowed.kind === 'file') {
    if (!pathIsWithin(target.directory, allowed.directory)) return false;
    try {
      if (!pathIsWithin(resolveMissingPathSuffix(target.directory), resolveMissingPathSuffix(allowed.directory))) {
        return false;
      }
      return !hasSymlinkBelow(target.directory, allowed.directory);
    } catch {
      return false;
    }
  }
  if ((target.kind === 's3' || target.kind === 'gs') && target.kind === allowed.kind) {
    const allowedObjects = allowed as { bucket: string; prefix: string };
    if (target.bucket !== allowedObjects.bucket) return false;
    return !allowedObjects.prefix || target.prefix === allowedObjects.prefix ||
      target.prefix.startsWith(`${allowedObjects.prefix}/`);
  }
  return false;
}

function pathIsWithin(target: string, allowed: string): boolean {
  const fromAllowed = relative(resolve(allowed), resolve(target));
  return fromAllowed === '' || (fromAllowed !== '..' && !fromAllowed.startsWith(`..${sep}`) && !isAbsolute(fromAllowed));
}

/** Resolves the existing prefix before appending path components that archival will create later. */
function resolveMissingPathSuffix(path: string): string {
  const absolute = resolve(path);
  try {
    return realpathSync(absolute);
  } catch (error) {
    if (!isMissingPathError(error)) throw error;
    try {
      if (lstatSync(absolute).isSymbolicLink()) {
        throw new Error('Archival path contains a dangling symbolic link', { cause: error });
      }
    } catch (statError) {
      if (!isMissingPathError(statError)) throw statError;
    }
    const parent = dirname(absolute);
    if (parent === absolute) throw error;
    return resolve(resolveMissingPathSuffix(parent), basename(absolute));
  }
}

/** Detects links below the allowed root while leaving an explicitly configured root symlink valid. */
function hasSymlinkBelow(target: string, allowed: string): boolean {
  let current = resolve(allowed);
  const suffix = relative(current, resolve(target));
  if (!suffix) return false;
  for (const segment of suffix.split(sep)) {
    if (!segment || segment === '.') continue;
    current = resolve(current, segment);
    try {
      if (lstatSync(current).isSymbolicLink()) return true;
    } catch (error) {
      if (isMissingPathError(error)) return false;
      throw error;
    }
  }
  return false;
}

function isMissingPathError(error: unknown): boolean {
  return Boolean(error && typeof error === 'object' && 'code' in error &&
    (error.code === 'ENOENT' || error.code === 'ENOTDIR'));
}
