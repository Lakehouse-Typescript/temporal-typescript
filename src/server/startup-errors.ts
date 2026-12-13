/**
 * Startup failure reporting. src/server.ts imports this module first, so the handler below is in place before any
 * other module runs its top-level code (several read and validate environment variables as they load).
 *
 * Until startup finishes, a configuration error stops the process with its message on one line instead of an
 * uncaught exception's stack trace. A configuration error is an EnvironmentConfigError, or any error whose message
 * names a TEMPORAL_ variable, which is how the server's setting validators word them. Other
 * errors are reported as Node reports an uncaught exception, stack included. Once the server is up the handler is
 * removed, so later failures keep Node's default handling.
 */
import { inspect } from 'node:util';
import { EnvironmentConfigError } from '../config/env.js';

export function isConfigurationError(error: unknown): error is Error {
  return error instanceof EnvironmentConfigError ||
    (error instanceof Error && /\bTEMPORAL_[A-Z0-9_]+\b/.test(error.message));
}

/** The line a startup failure is reported with. */
export function startupFailureReport(error: unknown): string {
  return isConfigurationError(error) ? `Invalid configuration: ${error.message}` : inspect(error);
}

function reportStartupFailure(error: unknown): void {
  // console.error, so that once structured logging is installed (TEMPORAL_LOG_FORMAT=json) this is a JSON line too.
  console.error(startupFailureReport(error));
  process.exit(1);
}

process.on('uncaughtException', reportStartupFailure);

/** Called once every listener is up: from then on, an uncaught error is reported by Node's default handler. */
export function startupFinished(): void {
  process.off('uncaughtException', reportStartupFailure);
}
