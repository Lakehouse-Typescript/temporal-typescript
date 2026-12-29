#!/usr/bin/env node
import { readFileSync } from 'node:fs';

const invokedName = process.argv[1]?.split(/[\\/]/).pop();
const cliName = invokedName === 'temporal-ts' || invokedName === 'temporal-typescript'
  ? invokedName
  : 'temporal';

const usage = `Usage: ${cliName} [options]

Start the Temporal service with the configured environment.

Options:
  -h, --help      Show this help
  -v, --version   Print the installed version

Configure the service with TEMPORAL_* environment variables.
See docs/configuration.md for the available settings.

Example:
  TEMPORAL_ADDRESS=127.0.0.1:7233 ${cliName}
`;

const args = process.argv.slice(2);
if (args.length === 1 && (args[0] === '--help' || args[0] === '-h')) {
  process.stdout.write(usage);
} else if (args.length === 1 && (args[0] === '--version' || args[0] === '-v')) {
  const { version } = JSON.parse(readFileSync(new URL('../package.json', import.meta.url), 'utf8'));
  process.stdout.write(`${version}\n`);
} else if (args.length > 0) {
  process.stderr.write(`Unknown arguments: ${args[0].split('=')[0]}\nRun ${cliName} --help for usage.\n`);
  process.exitCode = 2;
} else {
  await import('../dist/server.js');
}
