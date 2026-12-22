import type { NativeAsyncEventStore } from '../persistence/store.js';
import { temporalServerVersion } from '../temporal-client-compatibility.js';
import { takeTemporalSdkVersions, recordTemporalSdkVersion } from '../transport/sdk-version-recorder.js';
import { monotonicNow } from '../timers.js';

const versionCheckUrl = 'https://version-info.temporal.io/check';
const versionCheckIntervalMs = 24 * 60 * 60 * 1_000;
const versionCheckTimeoutMs = 10_000;
const maximumVersionResponseBytes = 1_000_000;
const maximumVersionTextLength = 100_000;

interface ReleaseInfo {
  version: string;
  releaseTime: { seconds: string; nanos: number };
  notes: string;
}

interface VersionAlert {
  message: string;
  severity: number;
}

export interface TemporalServerVersionInfo {
  current: ReleaseInfo;
  recommended: ReleaseInfo;
  instructions: string;
  alerts: VersionAlert[];
  lastUpdateTime: { seconds: string; nanos: number };
}

interface VersionCheckerOptions {
  clusterId: string;
  persistenceStore: string;
  enabled: boolean;
  onVersionInfo(info: TemporalServerVersionInfo): void;
}

type VersionInfoStore = Pick<NativeAsyncEventStore, 'getServerVersionInfo' | 'setServerVersionInfo'>;

function record(value: unknown, field: string): Record<string, unknown> {
  if (!value || typeof value !== 'object' || Array.isArray(value)) {
    throw new TypeError(`Version check ${field} must be an object`);
  }
  return value as Record<string, unknown>;
}

function nonEmptyText(value: unknown, field: string): string {
  if (typeof value !== 'string' || !value.trim() || value.length > maximumVersionTextLength) {
    throw new TypeError(`Version check ${field} is invalid`);
  }
  return value;
}

function optionalText(value: unknown, field: string): string {
  if (value === undefined || value === null) return '';
  if (typeof value !== 'string' || value.length > maximumVersionTextLength) {
    throw new TypeError(`Version check ${field} is invalid`);
  }
  return value;
}

function releaseInfo(value: unknown, field: string): ReleaseInfo {
  const release = record(value, field);
  const releaseTime = Number(release.release_time ?? 0);
  if (!Number.isSafeInteger(releaseTime) || releaseTime < 0) {
    throw new TypeError(`Version check ${field}.release_time is invalid`);
  }
  return {
    version: nonEmptyText(release.version, `${field}.version`),
    releaseTime: { seconds: String(releaseTime), nanos: 0 },
    notes: optionalText(release.notes, `${field}.notes`),
  };
}

function versionInfoFromResponse(value: unknown, now: number): TemporalServerVersionInfo {
  const response = record(value, 'response');
  if (!Array.isArray(response.products) || response.products.length > 1_000) {
    throw new TypeError('Version check response.products is invalid');
  }
  const product = response.products.map((entry, index) => record(entry, `products[${index}]`))
    .find(entry => entry.product === 'temporal-server');
  if (!product) throw new TypeError('Version check response has no temporal-server product');
  if (product.instructions !== undefined &&
    (typeof product.instructions !== 'string' || product.instructions.length > maximumVersionTextLength)) {
    throw new TypeError('Version check instructions are invalid');
  }
  const rawAlerts = product.alerts ?? [];
  if (!Array.isArray(rawAlerts) || rawAlerts.length > 1_000) throw new TypeError('Version check alerts are invalid');
  const alerts = rawAlerts.map((entry, index) => {
    const alert = record(entry, `alerts[${index}]`);
    const severity = Number(alert.severity ?? 0);
    if (!Number.isInteger(severity) || severity < 0 || severity > 3) {
      throw new TypeError(`Version check alerts[${index}].severity is invalid`);
    }
    return {
      message: optionalText(alert.message, `alerts[${index}].message`),
      severity,
    };
  });
  return {
    current: releaseInfo(product.current, 'current'),
    recommended: releaseInfo(product.recommended, 'recommended'),
    instructions: optionalText(product.instructions, 'instructions'),
    alerts,
    lastUpdateTime: {
      seconds: String(Math.floor(now / 1_000)),
      nanos: (now % 1_000) * 1_000_000,
    },
  };
}

export function parseStoredTemporalServerVersionInfo(value: string | undefined): TemporalServerVersionInfo | undefined {
  if (!value) return undefined;
  try {
    const parsed = JSON.parse(value) as unknown;
    const info = record(parsed, 'stored version info');
    const release = (item: unknown, field: string): ReleaseInfo => {
      const value = record(item, field);
      const seconds = String(value.releaseTime && typeof value.releaseTime === 'object'
        ? (value.releaseTime as Record<string, unknown>).seconds ?? '' : '');
      const nanos = Number(value.releaseTime && typeof value.releaseTime === 'object'
        ? (value.releaseTime as Record<string, unknown>).nanos ?? 0 : 0);
      if (!/^-?\d+$/.test(seconds) || !Number.isInteger(nanos) || nanos < 0 || nanos >= 1_000_000_000) {
        throw new TypeError(`Stored version info ${field}.releaseTime is invalid`);
      }
      return {
        version: nonEmptyText(value.version, `${field}.version`),
        releaseTime: { seconds, nanos },
        notes: optionalText(value.notes, `${field}.notes`),
      };
    };
    const timestamp = record(info.lastUpdateTime, 'stored version info.lastUpdateTime');
    const seconds = String(timestamp.seconds ?? '');
    const nanos = Number(timestamp.nanos ?? 0);
    if (!/^-?\d+$/.test(seconds) || !Number.isInteger(nanos) || nanos < 0 || nanos >= 1_000_000_000) {
      throw new TypeError('Stored version info.lastUpdateTime is invalid');
    }
    const alerts = info.alerts;
    if (!Array.isArray(alerts) || alerts.length > 1_000) throw new TypeError('Stored version info.alerts is invalid');
    const normalizedAlerts = alerts.map((entry, index) => {
      const alert = record(entry, `stored version info.alerts[${index}]`);
      const severity = Number(alert.severity ?? 0);
      if (!Number.isInteger(severity) || severity < 0 || severity > 3) {
        throw new TypeError(`Stored version info.alerts[${index}].severity is invalid`);
      }
      return { message: optionalText(alert.message, `alerts[${index}].message`), severity };
    });
    return {
      current: release(info.current, 'current'),
      recommended: release(info.recommended, 'recommended'),
      instructions: optionalText(info.instructions, 'instructions'),
      alerts: normalizedAlerts,
      lastUpdateTime: { seconds, nanos },
    };
  } catch {
    return undefined;
  }
}

async function readResponseBody(response: Response): Promise<string> {
  const contentLength = Number(response.headers.get('content-length') ?? 0);
  if (Number.isFinite(contentLength) && contentLength > maximumVersionResponseBytes) {
    await response.body?.cancel();
    throw new RangeError('Version check response is too large');
  }
  if (!response.body) return '';
  const reader = response.body.getReader();
  const chunks: Uint8Array[] = [];
  let size = 0;
  try {
    for (;;) {
      const { done, value } = await reader.read();
      if (done) break;
      size += value.byteLength;
      if (size > maximumVersionResponseBytes) {
        await reader.cancel();
        throw new RangeError('Version check response is too large');
      }
      chunks.push(value);
    }
  } finally {
    reader.releaseLock();
  }
  const body = new Uint8Array(size);
  let offset = 0;
  for (const chunk of chunks) {
    body.set(chunk, offset);
    offset += chunk.byteLength;
  }
  return new TextDecoder().decode(body);
}

function temporalRuntimeOs(): string {
  if (process.platform === 'win32') return 'windows';
  if (process.platform === 'sunos') return 'solaris';
  return process.platform;
}

function temporalRuntimeArch(): string {
  switch (process.arch) {
    case 'x64': return 'amd64';
    case 'ia32': return '386';
    default: return process.arch;
  }
}

export class TemporalServerVersionChecker {
  private timer: ReturnType<typeof setInterval> | undefined;
  private controller: AbortController | undefined;
  private inFlight: Promise<void> | undefined;
  private started = false;
  private closed = false;
  private lastFailureLogAt: number | undefined;

  constructor(
    private readonly store: VersionInfoStore,
    private readonly options: VersionCheckerOptions,
  ) {}

  async start(): Promise<void> {
    if (this.started || this.closed) return;
    this.started = true;
    let storedInfo: TemporalServerVersionInfo | undefined;
    try {
      storedInfo = parseStoredTemporalServerVersionInfo(await this.store.getServerVersionInfo());
      if (storedInfo) this.options.onVersionInfo(storedInfo);
    } catch {
      // Version recommendations do not gate server startup.
    }
    if (!this.options.enabled) return;
    if (!this.isFresh(storedInfo)) void this.checkNow();
    this.timer = setInterval(() => void this.checkNow(), versionCheckIntervalMs);
    this.timer.unref();
  }

  async close(): Promise<void> {
    if (this.closed) return;
    this.closed = true;
    if (this.timer) clearInterval(this.timer);
    this.controller?.abort();
    await this.inFlight?.catch(() => undefined);
  }

  private isFresh(info: TemporalServerVersionInfo | undefined): boolean {
    if (!info || info.current.version !== temporalServerVersion) return false;
    const seconds = Number(info.lastUpdateTime.seconds);
    const updatedAt = seconds * 1_000 + Math.floor(info.lastUpdateTime.nanos / 1_000_000);
    return Number.isSafeInteger(updatedAt) && Date.now() - updatedAt < 60 * 60 * 1_000;
  }

  private checkNow(): Promise<void> {
    if (this.closed) return Promise.resolve();
    if (this.inFlight) return this.inFlight;
    const run = this.performCheck().finally(() => {
      if (this.inFlight === run) this.inFlight = undefined;
    });
    this.inFlight = run;
    return run;
  }

  private async performCheck(): Promise<void> {
    const sdkInfo = takeTemporalSdkVersions();
    const controller = new AbortController();
    this.controller = controller;
    const timeout = setTimeout(() => controller.abort(), versionCheckTimeoutMs);
    const request = {
      product: 'temporal-server',
      version: temporalServerVersion,
      arch: temporalRuntimeArch(),
      os: temporalRuntimeOs(),
      db: this.options.persistenceStore,
      cluster: this.options.clusterId,
      timestamp: String(BigInt(Date.now()) * 1_000_000n),
      sdkInfo,
    };
    let connectionFailed = false;
    try {
      let response: Response;
      try {
        response = await fetch(versionCheckUrl, {
          method: 'POST',
          headers: { 'content-type': 'application/json' },
          body: JSON.stringify(request),
          redirect: 'error',
          signal: controller.signal,
        });
      } catch (error) {
        connectionFailed = true;
        throw error;
      }
      if (response.status !== 200) {
        await response.body?.cancel().catch(() => undefined);
        throw new Error(`Version check returned HTTP ${response.status}`);
      }
      const body = await readResponseBody(response);
      let parsed: unknown;
      try {
        parsed = JSON.parse(body) as unknown;
      } catch {
        throw new TypeError('Version check response is not valid JSON');
      }
      const info = versionInfoFromResponse(parsed, Date.now());
      if (this.closed) return;
      if (!await this.store.setServerVersionInfo(JSON.stringify(info))) {
        throw new Error('Version info was not saved');
      }
      this.options.onVersionInfo(info);
    } catch {
      for (const sdk of sdkInfo) recordTemporalSdkVersion(sdk.sdkName, sdk.sdkVersion);
      const now = monotonicNow();
      if (!this.closed && (this.lastFailureLogAt === undefined || now - this.lastFailureLogAt >= versionCheckIntervalMs)) {
        this.lastFailureLogAt = now;
        if (connectionFailed) {
          console.debug('Temporal server version service is unavailable; keeping the saved version information');
        } else {
          console.warn('Temporal server version check failed; keeping the saved version information');
        }
      }
    } finally {
      clearTimeout(timeout);
      if (this.controller === controller) this.controller = undefined;
    }
  }
}
