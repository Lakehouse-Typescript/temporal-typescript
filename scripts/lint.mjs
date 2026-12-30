import { execFileSync } from 'node:child_process';
import { createRequire } from 'node:module';
import { dirname, join } from 'node:path';

const require = createRequire(import.meta.url);
const root = dirname(require.resolve('oxlint/package.json'));
const cli = join(root, 'bin', 'oxlint');

function oxlint(...flags) {
  return execFileSync(
    process.execPath,
    [cli, '.', '--disable-nested-config', ...flags],
    {
      encoding: 'utf8',
      maxBuffer: 32 * 1024 * 1024,
      stdio: ['ignore', 'pipe', 'inherit'],
    },
  );
}

function checkFolders() {
  const maxFiles = 25;
  const counts = new Map();
  // Use the same ignore rules and file types as the code check.
  for (const file of oxlint('--debug', 'files').split(/\r?\n/u)) {
    if (file) {
      const folder = dirname(file);
      counts.set(folder, (counts.get(folder) ?? 0) + 1);
    }
  }
  for (const [folder, count] of counts) {
    if (count > maxFiles) {
      console.warn(`${folder}: warning: ${count} files (maximum ${maxFiles})`);
    }
  }
}

function reportCode() {
  const output = oxlint('--format', 'unix');
  const warnings = new Map();
  let total = 0;
  for (const line of output.split(/\r?\n/u)) {
    const rule = line.match(/\[Warning\/(.+)\]$/u)?.[1];
    if (rule) {
      const entry = warnings.get(rule) ?? { example: line, count: 0 };
      entry.count++;
      warnings.set(rule, entry);
      total++;
    }
  }
  if (total <= 50) {
    process.stdout.write(output);
    return;
  }
  for (const { example, count } of warnings.values()) {
    console.warn(`${example} (${count} total)`);
  }
  console.warn(`${total} warnings. Run npm run lint:code for all locations.`);
}

try {
  checkFolders();
  if (!process.argv.includes('--folders')) {
    reportCode();
  }
} catch (error) {
  if (error.stdout) {
    process.stdout.write(error.stdout);
  }
  if (!error.status) {
    throw error;
  }
  process.exitCode = error.status;
}
