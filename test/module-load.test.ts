import assert from 'node:assert/strict';
import { readdirSync, statSync } from 'node:fs';
import { join, relative } from 'node:path';
import { test } from 'node:test';
import { fileURLToPath, pathToFileURL } from 'node:url';

const sourceRoot = fileURLToPath(new URL('../src/', import.meta.url));

function sourceModules(directory: string): string[] {
  return readdirSync(directory).flatMap(entry => {
    const path = join(directory, entry);
    if (statSync(path).isDirectory()) return sourceModules(path);
    return path.endsWith('.ts') && !path.endsWith('.d.ts') ? [path] : [];
  });
}

// server.ts starts listeners at import time, so it is exercised by the process smoke test instead.
const modules = sourceModules(sourceRoot).filter(path => relative(sourceRoot, path) !== 'server.ts');

test('every source module loads together in one process', async () => {
  assert.ok(modules.length > 100, 'source tree discovery found the service modules');
  for (const path of modules) {
    await assert.doesNotReject(import(pathToFileURL(path).href), `${relative(sourceRoot, path)} failed to load`);
  }
});
