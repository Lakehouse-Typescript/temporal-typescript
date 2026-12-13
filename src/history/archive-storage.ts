import { randomUUID } from 'node:crypto';
import { lstat, mkdir, open, readFile, readdir, realpath, rename, rm } from 'node:fs/promises';
import { isAbsolute, relative, resolve, sep } from 'node:path';
import type { Bucket, GetFilesOptions, Storage } from '@google-cloud/storage';
import type { S3Client } from '@aws-sdk/client-s3';
import { importOptionalPackage } from '../optional-package.js';
import { parseArchivalUri } from './archival-uri.js';

// The cloud SDKs load on first use, so a server that archives only to files never loads them and they can be left
// out of an installation (`npm install --omit=optional`).
const loadS3 = () => importOptionalPackage(() => import('@aws-sdk/client-s3'), '@aws-sdk/client-s3', 's3:// archival');
const loadGoogleCloudStorage = () =>
  importOptionalPackage(() => import('@google-cloud/storage'), '@google-cloud/storage', 'gs:// archival');

export interface ArchiveObjectStore {
  get(key: string): Promise<string | undefined>;
  put(key: string, value: string): Promise<void>;
  list(prefix: string): Promise<string[]>;
}

export type ArchiveObjectStoreProviderFactory = (uri: URL) => ArchiveObjectStore;

export class ArchiveObjectStoreProviderRegistry {
  private readonly providers = new Map<string, ArchiveObjectStoreProviderFactory>();

  register(scheme: string, factory: ArchiveObjectStoreProviderFactory): void {
    const normalizedScheme = scheme.trim().toLowerCase();
    if (!/^[a-z][a-z\d+.-]*$/.test(normalizedScheme)) {
      throw new Error(`Archive storage provider scheme ${JSON.stringify(scheme)} is invalid`);
    }
    if (['file', 's3', 'gs'].includes(normalizedScheme)) {
      throw new Error(`Archive storage provider scheme ${normalizedScheme} is reserved`);
    }
    if (this.providers.has(normalizedScheme)) {
      throw new Error(`Archive storage provider scheme ${normalizedScheme} is already registered`);
    }
    this.providers.set(normalizedScheme, factory);
  }

  hasUri(uri: string): boolean {
    const parsed = parseArchivalUri(uri);
    return parsed.kind !== 'custom' || this.providers.has(parsed.scheme);
  }

  create(uri: URL): ArchiveObjectStore {
    const factory = this.providers.get(uri.protocol.slice(0, -1).toLowerCase());
    if (!factory) throw new Error(`No archive storage provider is registered for URI scheme ${uri.protocol.slice(0, -1)}`);
    return factory(uri);
  }
}

export const defaultArchiveObjectStoreProviders = new ArchiveObjectStoreProviderRegistry();

export function createArchiveObjectStore(
  uri: string,
  providers: ArchiveObjectStoreProviderRegistry = defaultArchiveObjectStoreProviders,
): ArchiveObjectStore {
  const parsed = parseArchivalUri(uri);
  if (parsed.kind === 'file') return new FileSystemArchiveObjectStore(parsed.directory);
  if (parsed.kind === 's3') return new S3ArchiveObjectStore(parsed.bucket, parsed.prefix);
  if (parsed.kind === 'gs') return new GoogleCloudArchiveObjectStore(parsed.bucket, parsed.prefix);
  return providers.create(parsed.uri);
}

export class FileSystemArchiveObjectStore implements ArchiveObjectStore {
  private readonly directory: string;

  constructor(directory: string) {
    if (!directory.trim()) throw new Error('Archive directory must not be empty');
    this.directory = resolve(directory);
  }

  async get(key: string): Promise<string | undefined> {
    const directory = await this.canonicalDirectory(false);
    if (!directory) return undefined;
    try {
      return await readFile(await this.pathFor(key, directory), 'utf8');
    } catch (error) {
      if (isFileNotFound(error)) return undefined;
      throw error;
    }
  }

  async put(key: string, value: string): Promise<void> {
    const directory = await this.canonicalDirectory(true);
    const path = await this.pathFor(key, directory, true);
    const temporaryPath = `${path}.${randomUUID()}.tmp`;
    const file = await open(temporaryPath, 'wx', 0o600);
    try {
      await file.writeFile(value);
      await file.sync();
    } catch (error) {
      await file.close();
      await rm(temporaryPath, { force: true });
      throw error;
    }
    await file.close();
    try {
      await rename(temporaryPath, path);
    } catch (error) {
      await rm(temporaryPath, { force: true });
      throw error;
    }
  }

  async list(prefix: string): Promise<string[]> {
    const directory = await this.canonicalDirectory(false);
    if (!directory) return [];
    const directoryKey = prefix.endsWith('/') ? prefix.slice(0, -1) : prefix;
    const startDirectory = directoryKey ? await this.pathFor(directoryKey, directory) : directory;
    const relativePrefix = relative(directory, startDirectory);
    const keyPrefix = relativePrefix ? `${relativePrefix.split(sep).join('/')}/` : '';
    const results: string[] = [];
    const visit = async (directory: string, currentPrefix: string): Promise<void> => {
      let entries;
      try {
        entries = await readdir(directory, { withFileTypes: true });
      } catch (error) {
        if (isFileNotFound(error)) return;
        throw error;
      }
      for (const entry of entries) {
        const entryKey = `${currentPrefix}${entry.name}`;
        const entryPath = resolve(directory, entry.name);
        if (entry.isDirectory()) await visit(entryPath, `${entryKey}/`);
        else if (entry.isFile()) results.push(entryKey);
      }
    };
    await visit(startDirectory, keyPrefix);
    return results;
  }

  private async canonicalDirectory(create: true): Promise<string>;
  private async canonicalDirectory(create: false): Promise<string | undefined>;
  private async canonicalDirectory(create: boolean): Promise<string | undefined> {
    if (create) await mkdir(this.directory, { recursive: true, mode: 0o700 });
    try {
      return await realpath(this.directory);
    } catch (error) {
      if (!create && isFileNotFound(error)) return undefined;
      throw error;
    }
  }

  private async pathFor(key: string, directory: string, createParents = false): Promise<string> {
    const segments = validateObjectKey(key);
    const path = resolve(directory, ...segments);
    const relativePath = relative(directory, path);
    if (!relativePath || relativePath === '..' || relativePath.startsWith(`..${sep}`) || isAbsolute(relativePath)) {
      throw new Error('Archive object key escapes its directory');
    }
    let current = directory;
    for (let index = 0; index < segments.length; index++) {
      const next = resolve(current, segments[index]!);
      if (createParents && index < segments.length - 1) {
        try {
          await mkdir(next, { mode: 0o700 });
        } catch (error) {
          if (!isAlreadyExists(error)) throw error;
        }
      }
      try {
        const entry = await lstat(next);
        if (entry.isSymbolicLink()) throw new Error('Archive object paths must stay within their configured directory');
        if (index < segments.length - 1 && !entry.isDirectory()) {
          throw new Error('Archive object path contains a non-directory parent');
        }
      } catch (error) {
        if (!isFileNotFound(error)) throw error;
        return resolve(next, ...segments.slice(index + 1));
      }
      current = next;
    }
    return current;
  }
}

export class S3ArchiveObjectStore implements ArchiveObjectStore {
  private clientPromise: Promise<S3Client> | undefined;
  private readonly prefix: string;

  constructor(private readonly bucket: string, prefix: string) {
    if (!bucket.trim()) throw new Error('S3 archive bucket must not be empty');
    this.prefix = prefix.replace(/^\/+|\/+$/g, '');
  }

  /** Created on first use rather than in the constructor, so a missing SDK fails the operation, not the process. */
  private client(): Promise<S3Client> {
    if (this.clientPromise) return this.clientPromise;
    const clientPromise = getS3Client();
    this.clientPromise = clientPromise;
    void clientPromise.catch(() => {
      if (this.clientPromise === clientPromise) this.clientPromise = undefined;
    });
    return clientPromise;
  }

  async get(key: string): Promise<string | undefined> {
    const objectKey = this.objectKey(key);
    const [client, { GetObjectCommand }] = await Promise.all([this.client(), loadS3()]);
    try {
      const result = await client.send(new GetObjectCommand({ Bucket: this.bucket, Key: objectKey }));
      return result.Body ? await result.Body.transformToString('utf-8') : undefined;
    } catch (error) {
      if (isS3ObjectNotFound(error)) return undefined;
      throw error;
    }
  }

  async put(key: string, value: string): Promise<void> {
    const [client, { PutObjectCommand }] = await Promise.all([this.client(), loadS3()]);
    await client.send(new PutObjectCommand({
      Bucket: this.bucket,
      Key: this.objectKey(key),
      Body: Buffer.from(value, 'utf8'),
      ContentType: 'application/json',
    }));
  }

  async list(prefix: string): Promise<string[]> {
    const objectPrefix = this.objectPrefix(prefix);
    const rootPrefix = this.prefix ? `${this.prefix}/` : '';
    const keys: string[] = [];
    const [client, { ListObjectsV2Command }] = await Promise.all([this.client(), loadS3()]);
    let continuationToken: string | undefined;
    const seenContinuationTokens = new Set<string>();
    do {
      if (continuationToken) seenContinuationTokens.add(continuationToken);
      const response = await client.send(new ListObjectsV2Command({
        Bucket: this.bucket,
        Prefix: objectPrefix,
        ContinuationToken: continuationToken,
      }));
      for (const object of response.Contents ?? []) {
        if (typeof object.Key === 'string' && object.Key.startsWith(rootPrefix)) {
          keys.push(object.Key.slice(rootPrefix.length));
        }
      }
      const nextContinuationToken = response.IsTruncated ? response.NextContinuationToken : undefined;
      if (response.IsTruncated && !nextContinuationToken) {
        throw new Error('S3 archive listing returned a truncated page without a continuation token');
      }
      if (nextContinuationToken && seenContinuationTokens.has(nextContinuationToken)) {
        throw new Error('S3 archive listing repeated a continuation token');
      }
      continuationToken = nextContinuationToken;
    } while (continuationToken);
    return keys;
  }

  private objectKey(key: string): string {
    const validated = validateObjectKey(key).join('/');
    return this.prefix ? `${this.prefix}/${validated}` : validated;
  }

  private objectPrefix(prefix: string): string {
    if (!prefix) return this.prefix ? `${this.prefix}/` : '';
    const hasTrailingSlash = prefix.endsWith('/');
    const validated = validateObjectKey(hasTrailingSlash ? prefix.slice(0, -1) : prefix).join('/');
    const combined = this.prefix ? `${this.prefix}/${validated}` : validated;
    return hasTrailingSlash ? `${combined}/` : combined;
  }
}

export class GoogleCloudArchiveObjectStore implements ArchiveObjectStore {
  private bucketPromise: Promise<Bucket> | undefined;
  private readonly prefix: string;

  constructor(private readonly bucket: string, prefix: string) {
    if (!bucket.trim()) throw new Error('Google Cloud Storage archive bucket must not be empty');
    this.prefix = prefix.replace(/^\/+|\/+$/g, '');
  }

  /** Created on first use rather than in the constructor, so a missing SDK fails the operation, not the process. */
  private bucketStorage(): Promise<Bucket> {
    if (this.bucketPromise) return this.bucketPromise;
    const bucketPromise = getGoogleCloudStorageClient().then(storage => storage.bucket(this.bucket));
    this.bucketPromise = bucketPromise;
    void bucketPromise.catch(() => {
      if (this.bucketPromise === bucketPromise) this.bucketPromise = undefined;
    });
    return bucketPromise;
  }

  async get(key: string): Promise<string | undefined> {
    const bucket = await this.bucketStorage();
    try {
      const [contents] = await bucket.file(this.objectKey(key)).download();
      return contents.toString('utf8');
    } catch (error) {
      if (isGoogleCloudObjectNotFound(error)) return undefined;
      throw error;
    }
  }

  async put(key: string, value: string): Promise<void> {
    await (await this.bucketStorage()).file(this.objectKey(key)).save(value, {
      resumable: false,
      metadata: { contentType: 'application/json' },
    });
  }

  async list(prefix: string): Promise<string[]> {
    const objectPrefix = this.objectPrefix(prefix);
    const rootPrefix = this.prefix ? `${this.prefix}/` : '';
    const keys: string[] = [];
    const bucket = await this.bucketStorage();
    let pageToken: string | undefined;
    const seenPageTokens = new Set<string>();
    for (;;) {
      if (pageToken) seenPageTokens.add(pageToken);
      const query: GetFilesOptions = {
        prefix: objectPrefix,
        maxResults: 1000,
        autoPaginate: false,
        ...(pageToken ? { pageToken } : {}),
      };
      const [files, nextQuery] = await bucket.getFiles(query);
      for (const file of files) {
        if (file.name.startsWith(rootPrefix)) keys.push(file.name.slice(rootPrefix.length));
      }
      const nextPageToken = nextQuery.pageToken;
      if (!nextPageToken) break;
      if (seenPageTokens.has(nextPageToken)) {
        throw new Error('Google Cloud Storage archive listing repeated a page token');
      }
      pageToken = nextPageToken;
    }
    return keys;
  }

  private objectKey(key: string): string {
    const validated = validateObjectKey(key).join('/');
    return this.prefix ? `${this.prefix}/${validated}` : validated;
  }

  private objectPrefix(prefix: string): string {
    if (!prefix) return this.prefix ? `${this.prefix}/` : '';
    const hasTrailingSlash = prefix.endsWith('/');
    const validated = validateObjectKey(hasTrailingSlash ? prefix.slice(0, -1) : prefix).join('/');
    const combined = this.prefix ? `${this.prefix}/${validated}` : validated;
    return hasTrailingSlash ? `${combined}/` : combined;
  }
}

const s3Clients = new Map<string, Promise<S3Client>>();
let googleCloudStorageClient: Promise<Storage> | undefined;

function getS3Client(): Promise<S3Client> {
  const endpoint = process.env.TEMPORAL_ARCHIVAL_S3_ENDPOINT?.trim();
  const region = process.env.AWS_REGION?.trim() || process.env.AWS_DEFAULT_REGION?.trim();
  const cacheKey = JSON.stringify([region ?? '', endpoint ?? '']);
  let client = s3Clients.get(cacheKey);
  if (!client) {
    client = loadS3().then(({ S3Client }) => new S3Client({
      ...(region ? { region } : {}),
      ...(endpoint ? { endpoint, forcePathStyle: true } : {}),
    }));
    // Do not keep a failed load; the next operation retries it and reports the same error.
    client.catch(() => s3Clients.delete(cacheKey));
    s3Clients.set(cacheKey, client);
  }
  return client;
}

function getGoogleCloudStorageClient(): Promise<Storage> {
  if (!googleCloudStorageClient) {
    const client = loadGoogleCloudStorage().then(({ Storage }) => new Storage());
    client.catch(() => { if (googleCloudStorageClient === client) googleCloudStorageClient = undefined; });
    googleCloudStorageClient = client;
  }
  return googleCloudStorageClient;
}

function validateObjectKey(key: string): string[] {
  if (!key || key.startsWith('/') || key.includes('\\')) throw new Error('Archive object key is invalid');
  const segments = key.split('/');
  if (segments.some(segment => !segment || segment === '.' || segment === '..')) {
    throw new Error('Archive object key contains an invalid path segment');
  }
  return segments;
}

function isFileNotFound(error: unknown): boolean {
  return Boolean(error && typeof error === 'object' && 'code' in error && error.code === 'ENOENT');
}

function isAlreadyExists(error: unknown): boolean {
  return Boolean(error && typeof error === 'object' && 'code' in error && error.code === 'EEXIST');
}

function isS3ObjectNotFound(error: unknown): boolean {
  if (!error || typeof error !== 'object') return false;
  const candidate = error as { name?: unknown; $metadata?: { httpStatusCode?: unknown } };
  return candidate.name === 'NoSuchKey' || candidate.name === 'NotFound' ||
    candidate.$metadata?.httpStatusCode === 404;
}

function isGoogleCloudObjectNotFound(error: unknown): boolean {
  if (!error || typeof error !== 'object') return false;
  const candidate = error as { code?: unknown; statusCode?: unknown };
  return candidate.code === 404 || candidate.statusCode === 404;
}
