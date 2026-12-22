import { MissingOptionalPackageError } from './error-definitions.js';
export { MissingOptionalPackageError } from './error-definitions.js';

/**
 * Runs `load` (an `import()` of `packageName`, written as a literal so it stays typed) and converts a missing-package
 * failure into `MissingOptionalPackageError`. Errors from inside the package, or a missing transitive dependency,
 * are rethrown unchanged.
 */
export async function importOptionalPackage<T>(load: () => Promise<T>, packageName: string, feature: string): Promise<T> {
  try {
    return await load();
  } catch (error) {
    if (isMissingPackage(error, packageName)) throw new MissingOptionalPackageError(packageName, feature, { cause: error });
    throw error;
  }
}

function isMissingPackage(error: unknown, packageName: string): boolean {
  if (!error || typeof error !== 'object') return false;
  const { code, message } = error as { code?: unknown; message?: unknown };
  return (code === 'ERR_MODULE_NOT_FOUND' || code === 'MODULE_NOT_FOUND') &&
    typeof message === 'string' && message.includes(`'${packageName}'`);
}
