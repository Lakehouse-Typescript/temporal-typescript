#!/usr/bin/env node
import { readFileSync } from 'node:fs';

const invokedName = process.argv[1]?.split(/[\\/]/).pop();
const cliName = invokedName === 'temporal-ts' || invokedName === 'temporal-typescript'
  ? invokedName
  : 'temporal';

const usage = `Usage:
  ${cliName}
  ${cliName} --help
  ${cliName} --version

Configure the service with TEMPORAL_* environment variables.
See docs/configuration.md for the available settings.
`;

const args = process.argv.slice(2);
if (args.length === 1 && (args[0] === '--help' || args[0] === '-h')) {
  process.stdout.write(usage);
} else if (args.length === 1 && (args[0] === '--version' || args[0] === '-v')) {
  const { version } = JSON.parse(readFileSync(new URL('../package.json', import.meta.url), 'utf8'));
  process.stdout.write(`${version}\n`);
} else if (args.length > 0) {
  process.stderr.write(`Unknown arguments: ${args.join(' ')}\n\n${usage}`);
  process.exitCode = 2;
} else {
  await import('../dist/server.js');
}
