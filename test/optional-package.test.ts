import assert from 'node:assert/strict';
import { createServer, type Server } from 'node:http';
import { test } from 'node:test';
import { S3ArchiveObjectStore } from '../src/history/archive-storage.js';
import { importOptionalPackage, MissingOptionalPackageError } from '../src/optional-package.js';

test('a missing optional package fails with an error that names it', async () => {
  const missing = 'temporal-test-package-that-is-not-installed';
  await assert.rejects(
    importOptionalPackage(() => import(missing), missing, 'Test feature'),
    (error: unknown) => error instanceof MissingOptionalPackageError && error.packageName === missing &&
      /Test feature needs the optional package temporal-test-package-that-is-not-installed/.test(error.message),
  );
});

test('other load failures are rethrown unchanged', async () => {
  const failure = new Error('package initialization failed');
  await assert.rejects(importOptionalPackage(() => Promise.reject(failure), 'some-package', 'Test feature'), failure);
  // A missing transitive dependency is not the package itself being absent.
  const transitive = Object.assign(new Error("Cannot find package 'left-pad' imported from x"), { code: 'ERR_MODULE_NOT_FOUND' });
  await assert.rejects(importOptionalPackage(() => Promise.reject(transitive), 'some-package', 'Test feature'), transitive);
});

/** A minimal path-style S3 endpoint holding objects in memory. */
async function fakeS3(): Promise<{ server: Server; endpoint: string; objects: Map<string, string> }> {
  const objects = new Map<string, string>();
  const server = createServer((request, response) => {
    const url = new URL(request.url ?? '/', 'http://localhost');
    const [, bucket, ...keyParts] = url.pathname.split('/');
    const key = decodeURIComponent(keyParts.join('/'));
    const chunks: Buffer[] = [];
    request.on('data', chunk => chunks.push(chunk as Buffer));
    request.on('end', () => {
      if (request.method === 'PUT') {
        objects.set(`${bucket}/${key}`, Buffer.concat(chunks).toString('utf8'));
        response.writeHead(200, { ETag: '"etag"' }).end();
      } else if (request.method === 'GET' && url.searchParams.get('list-type') === '2') {
        const prefix = url.searchParams.get('prefix') ?? '';
        const keys = [...objects.keys()].filter(name => name.startsWith(`${bucket}/${prefix}`))
          .map(name => name.slice(`${bucket}/`.length));
        response.writeHead(200, { 'Content-Type': 'application/xml' }).end(
          '<?xml version="1.0" encoding="UTF-8"?><ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">' +
          `<Name>${bucket}</Name><Prefix>${prefix}</Prefix><KeyCount>${keys.length}</KeyCount><MaxKeys>1000</MaxKeys>` +
          `<IsTruncated>false</IsTruncated>${keys.map(name => `<Contents><Key>${name}</Key><Size>1</Size></Contents>`).join('')}` +
          '</ListBucketResult>');
      } else if (request.method === 'GET' && objects.has(`${bucket}/${key}`)) {
        response.writeHead(200, { 'Content-Type': 'application/json' }).end(objects.get(`${bucket}/${key}`));
      } else {
        response.writeHead(404, { 'Content-Type': 'application/xml' })
          .end('<?xml version="1.0" encoding="UTF-8"?><Error><Code>NoSuchKey</Code><Message>missing</Message></Error>');
      }
    });
  });
  await new Promise<void>(resolve => server.listen(0, '127.0.0.1', resolve));
  return { server, endpoint: `http://127.0.0.1:${(server.address() as { port: number }).port}`, objects };
}

test('the S3 archive store loads its SDK on first use and round-trips objects', async () => {
  const s3 = await fakeS3();
  const saved = { ...process.env };
  Object.assign(process.env, {
    TEMPORAL_ARCHIVAL_S3_ENDPOINT: s3.endpoint, AWS_REGION: 'us-east-1',
    AWS_ACCESS_KEY_ID: 'test', AWS_SECRET_ACCESS_KEY: 'test',
  });
  try {
    const store = new S3ArchiveObjectStore('archive', 'temporal');
    await store.put('ns/run-1.json', '{"events":1}');
    await store.put('ns/run-2.json', '{"events":2}');
    assert.equal(await store.get('ns/run-1.json'), '{"events":1}');
    assert.equal(await store.get('ns/missing.json'), undefined);
    assert.deepEqual((await store.list('ns/')).sort(), ['ns/run-1.json', 'ns/run-2.json']);
    assert.deepEqual([...s3.objects.keys()].sort(), ['archive/temporal/ns/run-1.json', 'archive/temporal/ns/run-2.json']);
  } finally {
    for (const name of ['TEMPORAL_ARCHIVAL_S3_ENDPOINT', 'AWS_REGION', 'AWS_ACCESS_KEY_ID', 'AWS_SECRET_ACCESS_KEY']) {
      if (saved[name] === undefined) delete process.env[name];
      else process.env[name] = saved[name];
    }
    await new Promise<void>(resolve => s3.server.close(() => resolve()));
  }
});
