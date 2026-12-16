/** Check before loading the native SQLite binding, which requires Node-API 10. */
export function assertSqliteRuntimeSupported(versions: { node: string; napi?: string | undefined } = process.versions): void {
  const napi = versions.napi;
  if (napi !== undefined && /^\d+$/.test(napi) && Number(napi) >= 10) return;
  throw new Error(
    `Node.js ${versions.node} provides Node-API ${napi ?? 'unknown'}. ` +
    'SQLite requires Node.js 22.14 or newer on 22.x, or 23.6 or newer.',
  );
}
