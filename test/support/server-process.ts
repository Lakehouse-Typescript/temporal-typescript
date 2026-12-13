import { spawn, type ChildProcess } from 'node:child_process';
import { mkdtempSync, rmSync } from 'node:fs';
import { createServer, type Server } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import {
  credentials,
  makeGenericClientConstructor,
  type Client,
  type ServiceError,
} from '@grpc/grpc-js';
import { workflowServiceDefinition } from '../../src/transport/proto-service.js';
import { createFreshDatabase, sqlTestUrl, type FreshDatabase, type SqlBackend } from '../sql-test-databases.js';

const repositoryRoot = fileURLToPath(new URL('../../', import.meta.url));

export type RpcResponse = Record<string, any>;

type UnaryMethod = (
  request: Record<string, unknown>,
  options: { deadline: Date },
  callback: (error: ServiceError | null, response?: RpcResponse) => void,
) => unknown;

export interface BackendConfig {
  /** Display name used in test titles. */
  name: string;
  /** Builds the persistence environment for one server process; called once per launched server. */
  environment(dataDirectory: string): Promise<Record<string, string>> | Record<string, string>;
  /** Schema creation on a fresh database can be slow, notably MySQL's trigger-emulated foreign keys. */
  startupTimeoutMs?: number;
  /** Drops what `environment` created for it (a fresh database); call after the server has stopped. */
  release?(environment: Record<string, string>): Promise<void>;
}

/** SQLite always runs; PostgreSQL and MySQL run when their test URLs are set. */
export function availableBackends(): BackendConfig[] {
  const backends: BackendConfig[] = [{
    name: 'sqlite',
    environment: dataDirectory => ({
      TEMPORAL_PERSISTENCE_DRIVER: 'sqlite',
      TEMPORAL_DATABASE: join(dataDirectory, 'temporal.sqlite'),
    }),
  }];
  // Each launch gets its own database, dropped by `release` once its server has stopped.
  const created = new Map<string, FreshDatabase>();
  const sqlBackend = (backend: SqlBackend, startupTimeoutMs?: number): BackendConfig => ({
    name: backend,
    ...(startupTimeoutMs ? { startupTimeoutMs } : {}),
    environment: async () => {
      const database = await createFreshDatabase(backend);
      created.set(database.url, database);
      return { TEMPORAL_PERSISTENCE_DRIVER: backend, TEMPORAL_DATABASE_URL: database.url };
    },
    release: async environment => {
      const database = created.get(environment.TEMPORAL_DATABASE_URL ?? '');
      created.delete(database?.url ?? '');
      await database?.drop();
    },
  });
  if (sqlTestUrl('postgres')) backends.push(sqlBackend('postgres'));
  if (sqlTestUrl('mysql')) backends.push(sqlBackend('mysql', 300_000));
  return backends;
}

/** Ports handed out by this process, so two launches never receive the same port. */
const allocatedPorts = new Set<number>();

/**
 * Allocates `count` distinct free loopback ports. All listeners stay open until every port is
 * known, so the OS cannot hand the same port out twice in one call, and ports from earlier calls
 * are skipped.
 */
async function freePorts(count: number): Promise<number[]> {
  const servers: Server[] = [];
  const ports: number[] = [];
  try {
    while (ports.length < count) {
      const server = createServer();
      servers.push(server);
      const port = await new Promise<number>((resolve, reject) => {
        server.once('error', reject);
        server.listen(0, '127.0.0.1', () => {
          const address = server.address();
          if (address && typeof address === 'object') resolve(address.port);
          else reject(new Error('Unable to allocate a test port'));
        });
      });
      if (!allocatedPorts.has(port)) ports.push(port);
    }
  } finally {
    await Promise.all(servers.map(server => new Promise<void>(resolve => server.close(() => resolve()))));
  }
  for (const port of ports) allocatedPorts.add(port);
  return ports;
}

export interface ServerProcess {
  readonly frontendAddress: string;
  readonly healthUrl: string;
  /** The Prometheus scrape endpoint. */
  readonly metricsUrl: string;
  readonly output: () => string;
  stop(signal?: NodeJS.Signals): Promise<number | null>;
}

export interface LaunchOptions {
  environment: Record<string, string>;
  dataDirectory: string;
  startupTimeoutMs?: number;
  /** Modules to preload with `node --import`, after tsx. */
  preloadModules?: string[];
}

/** Starts `src/server.ts` in its own process with every listener on a free loopback port. */
export async function launchServer(options: LaunchOptions): Promise<ServerProcess> {
  const allocated = await freePorts(9);
  const ports = {
    frontend: allocated[0]!,
    history: allocated[1]!,
    matching: allocated[2]!,
    historyService: allocated[3]!,
    admin: allocated[4]!,
    http: allocated[5]!,
    health: allocated[6]!,
    matchingHealth: allocated[7]!,
    metrics: allocated[8]!,
  };
  const loopback = (port: number) => `127.0.0.1:${port}`;
  const environment: Record<string, string> = {
    PATH: process.env.PATH ?? '',
    HOME: process.env.HOME ?? '',
    TEMPORAL_ADDRESS: loopback(ports.frontend),
    TEMPORAL_HISTORY_ADDRESS: loopback(ports.history),
    TEMPORAL_HISTORY_TARGET: loopback(ports.history),
    TEMPORAL_MATCHING_ADDRESS: loopback(ports.matching),
    TEMPORAL_MATCHING_TARGET: loopback(ports.matching),
    TEMPORAL_HISTORY_SERVICE_ADDRESS: loopback(ports.historyService),
    TEMPORAL_HISTORY_SERVICE_TARGET: loopback(ports.historyService),
    TEMPORAL_ADMIN_ADDRESS: loopback(ports.admin),
    TEMPORAL_HTTP_HOST: '127.0.0.1',
    TEMPORAL_HTTP_PORT: String(ports.http),
    TEMPORAL_HEALTH_HOST: '127.0.0.1',
    TEMPORAL_HEALTH_PORT: String(ports.health),
    TEMPORAL_MATCHING_HEALTH_HOST: '127.0.0.1',
    TEMPORAL_MATCHING_HEALTH_PORT: String(ports.matchingHealth),
    TEMPORAL_METRICS_HOST: '127.0.0.1',
    TEMPORAL_METRICS_PORT: String(ports.metrics),
    // Default the history database to the data directory too, so no test ever writes ./temporal.sqlite in the repo.
    TEMPORAL_DATABASE: join(options.dataDirectory, 'temporal.sqlite'),
    TEMPORAL_MATCHING_DATABASE: join(options.dataDirectory, 'matching.sqlite'),
    TEMPORAL_VERSION_CHECK_DISABLED: 'true',
    ...options.environment,
  };
  let output = '';
  const child: ChildProcess = spawn(process.execPath, [
    '--import', 'tsx',
    ...(options.preloadModules ?? []).flatMap(module => ['--import', module]),
    'src/server.ts',
  ], {
    cwd: repositoryRoot,
    env: environment,
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  const echo = Boolean(process.env.TEMPORAL_E2E_DEBUG);
  child.stdout?.on('data', chunk => {
    output += String(chunk);
    if (echo) process.stderr.write(chunk);
  });
  child.stderr?.on('data', chunk => {
    output += String(chunk);
    if (echo) process.stderr.write(chunk);
  });
  const exited = new Promise<number | null>(resolve => child.once('exit', code => resolve(code)));
  let running = true;
  // A caller that exits without stopping the server (a crash, or a benchmark piped into `head` dying of EPIPE)
  // would otherwise leave it running against its database.
  const stopOnExit = (): void => { child.kill('SIGTERM'); };
  process.once('exit', stopOnExit);
  void exited.then(() => {
    running = false;
    process.off('exit', stopOnExit);
  });

  const healthUrl = `http://127.0.0.1:${ports.health}/healthz`;
  const deadline = Date.now() + (options.startupTimeoutMs ?? 60_000);
  for (;;) {
    if (!running) throw new Error(`Temporal server exited during startup:\n${output}`);
    try {
      const response = await fetch(healthUrl);
      if (response.ok) break;
    } catch {
      // The health listener is not bound yet.
    }
    if (Date.now() > deadline) {
      child.kill('SIGKILL');
      throw new Error(`Temporal server did not become healthy:\n${output}`);
    }
    await new Promise(resolve => setTimeout(resolve, 200));
  }

  return {
    frontendAddress: loopback(ports.frontend),
    healthUrl,
    metricsUrl: `http://127.0.0.1:${ports.metrics}/metrics`,
    output: () => output,
    async stop(signal: NodeJS.Signals = 'SIGTERM') {
      if (!running) return exited;
      child.kill(signal);
      const forced = setTimeout(() => child.kill('SIGKILL'), 45_000);
      try {
        return await exited;
      } finally {
        clearTimeout(forced);
      }
    },
  };
}

export function temporaryDataDirectory(): { path: string; remove(): void } {
  const path = mkdtempSync(join(tmpdir(), 'temporal-e2e-'));
  return { path, remove: () => rmSync(path, { recursive: true, force: true }) };
}

export interface WorkflowClient {
  call(methodName: string, request: Record<string, unknown>, timeoutMs?: number): Promise<RpcResponse>;
  close(): void;
}

export function workflowClient(address: string): WorkflowClient {
  const Constructor = makeGenericClientConstructor(workflowServiceDefinition, 'WorkflowService');
  const client = new Constructor(address, credentials.createInsecure()) as Client;
  return {
    call(methodName, request, timeoutMs = 10_000) {
      const method = (client as unknown as Record<string, UnaryMethod>)[methodName];
      if (!method) throw new Error(`WorkflowService client has no ${methodName} method`);
      return new Promise((resolve, reject) => {
        method.call(client, request, { deadline: new Date(Date.now() + timeoutMs) }, (error, response) => {
          if (error) reject(error);
          else resolve(response ?? {});
        });
      });
    },
    close: () => client.close(),
  };
}

/** Polls until the predicate holds, for background-processed effects such as timers. */
export async function eventually<T>(
  read: () => Promise<T>,
  accept: (value: T) => boolean,
  timeoutMs = 20_000,
): Promise<T> {
  const deadline = Date.now() + timeoutMs;
  let last: T = await read();
  while (!accept(last)) {
    if (Date.now() > deadline) return last;
    await new Promise(resolve => setTimeout(resolve, 200));
    last = await read();
  }
  return last;
}
