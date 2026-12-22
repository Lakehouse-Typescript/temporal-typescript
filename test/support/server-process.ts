import { spawn, type ChildProcess } from 'node:child_process';
import { randomUUID } from 'node:crypto';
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
import { adminServiceDefinition, operatorServiceDefinition, workflowServiceDefinition } from '../../src/transport/proto-service.js';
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

  const cassandraContactPoints = process.env.TEMPORAL_TEST_CASSANDRA_CONTACT_POINTS?.trim();
  if (cassandraContactPoints) {
    const contactPoints = cassandraContactPoints.split(',').map(value => value.trim()).filter(Boolean);
    const port = Number(process.env.TEMPORAL_TEST_CASSANDRA_PORT ?? 9042);
    const localDataCenter = process.env.TEMPORAL_TEST_CASSANDRA_LOCAL_DATACENTER?.trim() || 'datacenter1';
    const username = process.env.TEMPORAL_TEST_CASSANDRA_USERNAME;
    const password = process.env.TEMPORAL_TEST_CASSANDRA_PASSWORD;
    let keyspace: string | undefined;
    backends.push({
      name: 'cassandra',
      startupTimeoutMs: 300_000,
      environment: async () => {
        const { Client, auth } = await import('cassandra-driver');
        const keyspaceName = `tt_${process.pid}_${randomUUID().replaceAll('-', '').slice(0, 24)}`;
        keyspace = keyspaceName;
        const client = new Client({
          contactPoints,
          localDataCenter,
          protocolOptions: { port },
          socketOptions: { connectTimeout: 5_000 },
          ...(username !== undefined ? { authProvider: new auth.PlainTextAuthProvider(username, password ?? '') } : {}),
        });
        try {
          await client.connect();
          await client.execute(`CREATE KEYSPACE "${keyspaceName}" WITH replication =
            {'class': 'SimpleStrategy', 'replication_factor': 1}`);
        } catch (error) {
          await client.shutdown();
          keyspace = undefined;
          throw error;
        }
        await client.shutdown();
        return {
          TEMPORAL_PERSISTENCE_DRIVER: 'cassandra',
          TEMPORAL_CASSANDRA_CONTACT_POINTS: contactPoints.join(','),
          TEMPORAL_CASSANDRA_PORT: String(port),
          TEMPORAL_CASSANDRA_LOCAL_DATACENTER: localDataCenter,
          TEMPORAL_CASSANDRA_KEYSPACE: keyspaceName,
          ...(username !== undefined ? { TEMPORAL_CASSANDRA_USERNAME: username } : {}),
          ...(password !== undefined ? { TEMPORAL_CASSANDRA_PASSWORD: password } : {}),
        };
      },
      release: async () => {
        const keyspaceName = keyspace;
        if (!keyspaceName) return;
        const { Client, auth } = await import('cassandra-driver');
        const client = new Client({
          contactPoints,
          localDataCenter,
          protocolOptions: { port },
          socketOptions: { connectTimeout: 5_000, readTimeout: 60_000 },
          ...(username !== undefined ? { authProvider: new auth.PlainTextAuthProvider(username, password ?? '') } : {}),
        });
        try {
          await client.connect();
          await client.execute(`DROP KEYSPACE IF EXISTS "${keyspaceName}"`);
        } finally {
          await client.shutdown();
          keyspace = undefined;
        }
      },
    });
  }

  const visibilityDriver = process.env.TEMPORAL_TEST_VISIBILITY_DRIVER?.trim().toLowerCase();
  const visibilityUrl = process.env.TEMPORAL_TEST_VISIBILITY_URL?.trim();
  if (sqlTestUrl('postgres') && visibilityUrl &&
    (visibilityDriver === 'elasticsearch' || visibilityDriver === 'opensearch')) {
    let database: FreshDatabase | undefined;
    let index: string | undefined;
    backends.push({
      name: `postgres + ${visibilityDriver} visibility`,
      startupTimeoutMs: 300_000,
      environment: async () => {
        const username = process.env.TEMPORAL_TEST_VISIBILITY_USERNAME;
        const password = process.env.TEMPORAL_TEST_VISIBILITY_PASSWORD;
        const token = process.env.TEMPORAL_TEST_VISIBILITY_TOKEN;
        const headers = new Headers();
        if (token) headers.set('authorization', `Bearer ${token}`);
        else if (username !== undefined) headers.set('authorization',
          `Basic ${Buffer.from(`${username}:${password ?? ''}`).toString('base64')}`);
        const deadline = Date.now() + 120_000;
        let ready = false;
        while (Date.now() < deadline) {
          try {
            const response = await fetch(visibilityUrl, { headers, signal: AbortSignal.timeout(3_000) });
            await response.arrayBuffer();
            if (response.status < 500) {
              ready = true;
              break;
            }
          } catch {
            // The integration service is still starting.
          }
          await new Promise(resolve => setTimeout(resolve, 1_000));
        }
        if (!ready) throw new Error(`Visibility service did not become ready at ${visibilityUrl}`);
        database = await createFreshDatabase('postgres');
        index = `temporal-test-${process.pid}-${randomUUID()}`.toLowerCase();
        return {
          TEMPORAL_PERSISTENCE_DRIVER: 'postgres',
          TEMPORAL_DATABASE_URL: database.url,
          TEMPORAL_VISIBILITY_DRIVER: visibilityDriver,
          TEMPORAL_VISIBILITY_URL: visibilityUrl,
          TEMPORAL_VISIBILITY_INDEX: index,
          ...(username !== undefined ? { TEMPORAL_VISIBILITY_USERNAME: username } : {}),
          ...(password !== undefined ? { TEMPORAL_VISIBILITY_PASSWORD: password } : {}),
          ...(token ? { TEMPORAL_VISIBILITY_TOKEN: token } : {}),
        };
      },
      release: async environment => {
        const username = environment.TEMPORAL_VISIBILITY_USERNAME;
        const password = environment.TEMPORAL_VISIBILITY_PASSWORD;
        const token = environment.TEMPORAL_VISIBILITY_TOKEN;
        const headers = new Headers();
        if (token) headers.set('authorization', `Bearer ${token}`);
        else if (username !== undefined) headers.set('authorization',
          `Basic ${Buffer.from(`${username}:${password ?? ''}`).toString('base64')}`);
        try {
          if (index) {
            const response = await fetch(`${visibilityUrl}/${encodeURIComponent(index)}`, {
              method: 'DELETE', headers, signal: AbortSignal.timeout(10_000),
            });
            if (!response.ok && response.status !== 404) {
              await response.arrayBuffer();
              throw new Error(`Unable to delete visibility test index ${index}: HTTP ${response.status}`);
            }
          }
        } finally {
          await database?.drop();
          database = undefined;
          index = undefined;
        }
      },
    });
  }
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
  readonly historyAddress: string;
  readonly matchingAddress: string;
  readonly historyServiceAddress: string;
  readonly adminAddress: string;
  readonly httpUrl: string;
  readonly httpAddress: string;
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
  /** Run a built server entry point instead of the TypeScript source. */
  serverEntry?: string;
  /** Write a CPU profile when the server exits. */
  cpuProfileDirectory?: string;
  /** Modules to preload with `node --import`, after tsx. */
  preloadModules?: string[];
  /** Bind addresses reserved in advance for a deployment with multiple service roles. */
  addresses?: ServerAddresses;
}

export interface ServerAddresses {
  frontendAddress: string;
  historyAddress: string;
  matchingAddress: string;
  historyServiceAddress: string;
  adminAddress: string;
  httpAddress: string;
  healthAddress: string;
  matchingHealthAddress: string;
  metricsAddress: string;
}

/** Reserves a process's full set of loopback listener addresses before a role is started. */
export async function reserveServerAddresses(): Promise<ServerAddresses> {
  const allocated = await freePorts(9);
  const loopback = (port: number) => `127.0.0.1:${port}`;
  return {
    frontendAddress: loopback(allocated[0]!),
    historyAddress: loopback(allocated[1]!),
    matchingAddress: loopback(allocated[2]!),
    historyServiceAddress: loopback(allocated[3]!),
    adminAddress: loopback(allocated[4]!),
    httpAddress: loopback(allocated[5]!),
    healthAddress: loopback(allocated[6]!),
    matchingHealthAddress: loopback(allocated[7]!),
    metricsAddress: loopback(allocated[8]!),
  };
}

/** Starts the server in its own process with every listener on a free loopback port. */
export async function launchServer(options: LaunchOptions): Promise<ServerProcess> {
  return launchServerAttempt(options, 0);
}

async function launchServerAttempt(
  options: LaunchOptions,
  addressRetry: number,
): Promise<ServerProcess> {
  const addresses = options.addresses ?? await reserveServerAddresses();
  const port = (address: string) => Number(address.slice(address.lastIndexOf(':') + 1));
  const environment: Record<string, string> = {
    PATH: process.env.PATH ?? '',
    HOME: process.env.HOME ?? '',
    TEMPORAL_ADDRESS: addresses.frontendAddress,
    TEMPORAL_HISTORY_ADDRESS: addresses.historyAddress,
    TEMPORAL_HISTORY_TARGET: addresses.historyAddress,
    TEMPORAL_MATCHING_ADDRESS: addresses.matchingAddress,
    TEMPORAL_MATCHING_TARGET: addresses.matchingAddress,
    TEMPORAL_HISTORY_SERVICE_ADDRESS: addresses.historyServiceAddress,
    TEMPORAL_HISTORY_SERVICE_TARGET: addresses.historyServiceAddress,
    TEMPORAL_ADMIN_ADDRESS: addresses.adminAddress,
    TEMPORAL_HTTP_HOST: '127.0.0.1',
    TEMPORAL_HTTP_PORT: String(port(addresses.httpAddress)),
    TEMPORAL_HEALTH_HOST: '127.0.0.1',
    TEMPORAL_HEALTH_PORT: String(port(addresses.healthAddress)),
    TEMPORAL_MATCHING_HEALTH_HOST: '127.0.0.1',
    TEMPORAL_MATCHING_HEALTH_PORT: String(port(addresses.matchingHealthAddress)),
    TEMPORAL_METRICS_HOST: '127.0.0.1',
    TEMPORAL_METRICS_PORT: String(port(addresses.metricsAddress)),
    // Default the history database to the data directory too, so no test ever writes ./temporal.sqlite in the repo.
    TEMPORAL_DATABASE: join(options.dataDirectory, 'temporal.sqlite'),
    TEMPORAL_MATCHING_DATABASE: join(options.dataDirectory, 'matching.sqlite'),
    TEMPORAL_VERSION_CHECK_DISABLED: 'true',
    ...options.environment,
  };
  let output = '';
  const child: ChildProcess = spawn(process.execPath, [
    ...(options.cpuProfileDirectory
      ? ['--cpu-prof', `--cpu-prof-dir=${options.cpuProfileDirectory}`]
      : []),
    ...(options.serverEntry ? [] : ['--import', 'tsx']),
    ...(options.preloadModules ?? []).flatMap(module => ['--import', module]),
    options.serverEntry ?? 'src/server.ts',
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
  let processError: Error | undefined;
  child.on('error', error => { processError ??= error; });
  const exited = new Promise<number | null>(resolve => child.once('close', code => resolve(code)));
  let running = true;
  // A caller that exits without stopping the server (a crash, or a benchmark piped into `head` dying of EPIPE)
  // would otherwise leave it running against its database.
  const stopOnExit = (): void => { child.kill('SIGTERM'); };
  process.once('exit', stopOnExit);
  void exited.then(() => {
    running = false;
    process.off('exit', stopOnExit);
  });

  const serviceRole = environment.TEMPORAL_SERVICE_ROLE ?? 'all';
  const healthUrl = serviceRole === 'matching'
    ? `http://${addresses.matchingHealthAddress}/healthz`
    : `http://${addresses.healthAddress}/healthz`;
  const readinessUrl = serviceRole === 'api' ? `http://${addresses.httpAddress}/` : healthUrl;
  const deadline = Date.now() + (options.startupTimeoutMs ?? 60_000);
  for (;;) {
    if (processError) {
      await exited;
      process.off('exit', stopOnExit);
      throw new Error(`Temporal server process failed to start: ${processError.message}\n${output}`, { cause: processError });
    }
    if (!running) {
      await exited;
      process.off('exit', stopOnExit);
      const customListeners = Object.keys(options.environment).some(key =>
        /_(?:ADDRESS|TARGET|HOST|PORT)$/.test(key));
      if (options.addresses === undefined && !customListeners && addressRetry < 4 &&
        output.includes('EADDRINUSE')) {
        return launchServerAttempt(options, addressRetry + 1);
      }
      throw new Error(`Temporal server exited during startup:\n${output}`);
    }
    try {
      const requestTimeoutMs = Math.max(1, Math.min(5_000, deadline - Date.now()));
      const response = await fetch(readinessUrl, { signal: AbortSignal.timeout(requestTimeoutMs) });
      const ready = response.ok || (serviceRole === 'api' && response.status < 500);
      await response.arrayBuffer();
      if (ready && Date.now() < deadline) break;
    } catch {
      // The health listener is not bound yet.
    }
    if (Date.now() >= deadline) {
      child.kill('SIGKILL');
      await exited;
      process.off('exit', stopOnExit);
      throw new Error(`Temporal server did not become healthy:\n${output}`);
    }
    await new Promise(resolve => setTimeout(resolve, Math.min(200, deadline - Date.now())));
  }

  return {
    ...addresses,
    httpUrl: `http://${addresses.httpAddress}`,
    healthUrl,
    metricsUrl: `http://${addresses.metricsAddress}/metrics`,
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

export interface ServiceClient {
  call(methodName: string, request: Record<string, unknown>, timeoutMs?: number): Promise<RpcResponse>;
  close(): void;
}

export type WorkflowClient = ServiceClient;

export function workflowClient(address: string): WorkflowClient {
  return serviceClient(address, workflowServiceDefinition, 'WorkflowService');
}

export function operatorClient(address: string): ServiceClient {
  return serviceClient(address, operatorServiceDefinition, 'OperatorService');
}

function serviceClient(address: string, definition: typeof workflowServiceDefinition, serviceName: string): ServiceClient {
  const Constructor = makeGenericClientConstructor(definition, serviceName);
  const client = new Constructor(address, credentials.createInsecure()) as Client;
  return {
    call(methodName, request, timeoutMs = 10_000) {
      const method = (client as unknown as Record<string, UnaryMethod>)[methodName];
      if (!method) throw new Error(`${serviceName} client has no ${methodName} method`);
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

export function adminClient(address: string): WorkflowClient {
  const Constructor = makeGenericClientConstructor(adminServiceDefinition, 'AdminService');
  const client = new Constructor(address, credentials.createInsecure()) as Client;
  return {
    call(methodName, request, timeoutMs = 10_000) {
      const method = (client as unknown as Record<string, UnaryMethod>)[methodName];
      if (!method) throw new Error(`AdminService client has no ${methodName} method`);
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
