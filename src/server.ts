/** Command-line entry point. Process-wide logging and signal handling live here. */
import { installStructuredConsole, logFormatFromEnvironment, logLevelFromEnvironment } from './logging.js';
import { installStartupFailureHandler, startupFailureReport } from './server/startup-errors.js';
import type { TemporalServer } from './index.js';

const stopReportingStartupFailures = installStartupFailureHandler();
let server: TemporalServer | undefined;
let shutdownRequested = false;
let stopping = false;
const stop = (): void => {
  shutdownRequested = true;
  if (!server || stopping) return;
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
  for (const failure of failures) {
    console.error(failure instanceof Error && failure.message.includes('could not listen on')
      ? failure.message : startupFailureReport(failure));
  }
  process.exit(1);
}
