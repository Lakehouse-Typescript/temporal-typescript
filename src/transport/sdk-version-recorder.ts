export interface TemporalSdkVersion {
  sdkName: string;
  sdkVersion: string;
}

const maximumRecordedSdkVersions = 100;
const maximumSdkFieldLength = 256;
const recordedSdkVersions = new Map<string, TemporalSdkVersion>();

export function recordTemporalSdkVersion(sdkName: string, sdkVersion: string): void {
  if (!sdkName || !sdkVersion || sdkName.length > maximumSdkFieldLength || sdkVersion.length > maximumSdkFieldLength) return;
  if (recordedSdkVersions.size >= maximumRecordedSdkVersions) return;
  const key = `${sdkName}\u0000${sdkVersion}`;
  if (!recordedSdkVersions.has(key)) recordedSdkVersions.set(key, { sdkName, sdkVersion });
}

export function takeTemporalSdkVersions(): TemporalSdkVersion[] {
  const versions = [...recordedSdkVersions.values()];
  recordedSdkVersions.clear();
  return versions;
}
