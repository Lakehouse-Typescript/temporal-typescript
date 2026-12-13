export function configuredByteLimit(variable: string, fallback: number, maximum: number): number {
  const raw = process.env[variable]?.trim();
  if (!raw) return fallback;
  const value = Number(raw);
  if (!Number.isSafeInteger(value) || value < 1 || value > maximum) {
    throw new Error(`${variable} must be an integer between 1 and ${maximum} bytes`);
  }
  return value;
}

export const maxWorkerBuildIdLengthBytes = configuredByteLimit('TEMPORAL_WORKER_BUILD_ID_SIZE_LIMIT', 255, 255);
