const blocked = /^(?:@aws-sdk\/|@google-cloud\/|@smithy\/|google-auth-library(?:\/|$)|cassandra-driver(?:\/|$))/;

export async function resolve(specifier, context, nextResolve) {
  if (blocked.test(specifier)) {
    const error = new Error(`Cannot find package '${specifier}' imported from ${context.parentURL ?? 'the entry point'}`);
    error.code = 'ERR_MODULE_NOT_FOUND';
    throw error;
  }
  return nextResolve(specifier, context);
}
