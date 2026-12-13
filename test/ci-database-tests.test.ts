/**
 * CI runs the PostgreSQL and MySQL cases of a test only through `npm run test:databases`, the one job that sets
 * TEMPORAL_TEST_POSTGRES_URL / TEMPORAL_TEST_MYSQL_URL. Everywhere else those cases skip. This checks that every test
 * file with database cases is matched by that script, so a new one cannot skip in CI unnoticed.
 */
import assert from 'node:assert/strict';
import { readdirSync, readFileSync } from 'node:fs';
import { test } from 'node:test';

const databaseCases = /historyContract\(|sqlTestOptions\(|openHistoryStore\(|historyStoreTestOptions\(|TEMPORAL_TEST_(?:POSTGRES|MYSQL)_URL|availableBackends\(/;

/** Converts a shell pattern as npm passes it (`*` and `{a,b}`, no `/` inside either) to a regular expression. */
function patternToRegExp(pattern: string): RegExp {
  const source = pattern.replace(/[.+^$()|[\]\\]/g, '\\$&')
    .replace(/\{([^}]*)\}/g, (_, alternatives: string) => `(?:${alternatives.split(',').join('|')})`)
    .replace(/\*/g, '[^/]*');
  return new RegExp(`^${source}$`);
}

test('every test file with database cases runs in the CI database job', () => {
  const packageJson = JSON.parse(readFileSync(new URL('../package.json', import.meta.url), 'utf8')) as {
    scripts: Record<string, string>;
  };
  const script = packageJson.scripts['test:databases'];
  assert.ok(script, 'package.json defines test:databases');
  const patterns = script.split(/\s+/).map(word => word.replace(/^'|'$/g, '')).filter(word => word.startsWith('test/'))
    .map(patternToRegExp);
  const testDirectory = new URL('./', import.meta.url);
  const missing = readdirSync(testDirectory)
    .filter(name => name.endsWith('.test.ts') && name !== 'ci-database-tests.test.ts')
    .filter(name => databaseCases.test(readFileSync(new URL(name, testDirectory), 'utf8')))
    .map(name => `test/${name}`)
    .filter(path => !patterns.some(pattern => pattern.test(path)));
  assert.deepEqual(missing, [], 'add these to the test:databases script in package.json');
});
