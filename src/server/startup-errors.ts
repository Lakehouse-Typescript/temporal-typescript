/**
 * Startup failure reporting for the CLI. The CLI installs the handler before loading the server modules.
 *
 * Until startup finishes, a configuration error stops the process with its message on one line instead of an
 * uncaught exception's stack trace. A configuration error is an EnvironmentConfigError, or any error whose message
 * names a TEMPORAL_ variable, which is how the server's setting validators word them. A listener that cannot bind and
 * a database that cannot be opened are also reported by message alone. Other errors are reported as Node reports an
 * uncaught exception, stack included. Once the server is up the handler is removed, so later failures keep Node's
 * default handling.
 */
import { inspect } from 'node:util';
import { EnvironmentConfigError } from '../config/env.js';

export function isConfigurationError(error: unknown): error is Error {
  return error instanceof EnvironmentConfigError ||
    (error instanceof Error && /\bTEMPORAL_[A-Z0-9_]+\b/.test(error.message));
}

/** The line a startup failure is reported with. */
export function startupFailureReport(error: unknown): string {
  if (error instanceof Error && /^Temporal TypeScript .*?could not (?:listen on|connect to|open) /.test(error.message)) {
    return error.message;
  }
  return isConfigurationError(error) ? `Invalid configuration: ${error.message}` : inspect(error);
}

function reportStartupFailure(error: unknown): void {
  // console.error, so that once structured logging is installed (TEMPORAL_LOG_FORMAT=json) this is a JSON line too.
  console.error(startupFailureReport(error));
  process.exit(1);
}

/** Installs the CLI's startup-only handler and returns a function that removes it. */
export function installStartupFailureHandler(): () => void {
  process.on('uncaughtException', reportStartupFailure);
  return () => { process.off('uncaughtException', reportStartupFailure); };
}
