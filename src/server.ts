/** Command-line entry point. Process-wide logging and signal handling live here. */
import { installStructuredConsole, logFormatFromEnvironment, logLevelFromEnvironment } from './logging.js';
import { installStartupFailureHandler, startupFailureReport } from './server/startup-errors.js';
import type { TemporalServer } from './index.js';

const stopReportingStartupFailures = installStartupFailureHandler();
let server: TemporalServer | undefined;
let shutdownRequested = false;
let stopping = false;
/** How long startup may continue after a stop signal; a database that never answers would hold it much longer. */
const startupStopGraceMs = 5_000;
const stop = (): void => {
  shutdownRequested = true;
  if (!server) {
    setTimeout(() => {
      if (server) return;
      console.error('Temporal TypeScript was told to stop before it finished starting');
      process.exit(1);
    }, startupStopGraceMs).unref();
    return;
  }
  if (stopping) return;
  stopping = true;
  void server.close().then(() => process.exit(0), error => {
    console.error('Shutdown error', error);
    process.exit(1);
  });
};
process.once('SIGINT', stop);
process.once('SIGTERM', stop);
try {
  installStructuredConsole({ format: logFormatFromEnvironment(), level: logLevelFromEnvironment() });
  const { startTemporalServer } = await import('./index.js');
  server = await startTemporalServer();
  stopReportingStartupFailures();
  if (shutdownRequested) stop();
} catch (error) {
  stopReportingStartupFailures();
  const failures = error instanceof AggregateError ? error.errors : [error];
  for (const failure of failures) console.error(startupFailureReport(failure));
  process.exit(1);
}
