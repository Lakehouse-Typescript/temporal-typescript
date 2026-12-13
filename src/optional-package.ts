/**
 * Loads a package that only some deployments need (cloud SDKs for archival and worker providers). These packages are
 * `optionalDependencies`, so an installation with `npm install --omit=optional` lacks them; using a feature that needs
 * one then fails that operation with an error naming the package, instead of failing server startup.
 */
export class MissingOptionalPackageError extends Error {
  constructor(readonly packageName: string, feature: string, options: { cause?: unknown } = {}) {
    super(`${feature} needs the optional package ${packageName}, which is not installed; run npm install ${packageName}`,
      options);
    this.name = 'MissingOptionalPackageError';
  }
}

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
