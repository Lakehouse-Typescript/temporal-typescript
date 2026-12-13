import { readFileSync } from 'node:fs';
import type { ConnectionOptions as TlsConnectionOptions } from 'node:tls';
import { Client, types, type ClientOptions, type QueryOptions } from 'cassandra-driver';
import { initializeCassandraHistorySchema } from './cassandra-history-schema.js';
import { initializeCassandraMatchingSchema } from './cassandra-matching-schema.js';
import { initializeCassandraNamespaceSchema } from './cassandra-namespaces.js';

export { cassandraInt64 } from './cassandra-int64.js';

export const DEFAULT_CASSANDRA_REQUEST_TIMEOUT_MS = 12_000;

export interface CassandraConnectionConfig {
  contactPoints: string[];
  localDataCenter: string;
  keyspace: string;
  port: number;
  connectTimeoutMs: number;
  requestTimeoutMs: number;
  username?: string;
  password?: string;
  tls?: TlsConnectionOptions;
}

export interface CassandraStatement {
  query: string;
  parameters?: readonly unknown[];
}

export interface CassandraConnectionOptions {
  initializeHistorySchema?: boolean;
  initializeMatchingSchema?: boolean;
  initializeNamespaceSchema?: boolean;
}

function positiveIntegerSetting(value: string | undefined, setting: string, fallback: number): number {
  if (value === undefined || value.trim() === '') return fallback;
  const parsed = Number(value);
  if (!Number.isSafeInteger(parsed) || parsed < 1) {
    throw new Error(`${setting} must be a positive safe integer`);
  }
  return parsed;
}

function booleanSetting(value: string | undefined, setting: string, fallback: boolean): boolean {
  if (value === undefined || value.trim() === '') return fallback;
  if (/^(true|1|yes)$/i.test(value.trim())) return true;
  if (/^(false|0|no)$/i.test(value.trim())) return false;
  throw new Error(`${setting} must be true or false`);
}

export function cassandraConnectionConfigFromEnvironment(
  environment: NodeJS.ProcessEnv = process.env,
): CassandraConnectionConfig {
  const contactPoints = (environment.TEMPORAL_CASSANDRA_CONTACT_POINTS ?? '127.0.0.1')
    .split(',').map(value => value.trim()).filter(Boolean);
  const localDataCenter = (environment.TEMPORAL_CASSANDRA_LOCAL_DATACENTER ?? 'datacenter1').trim();
  const keyspace = (environment.TEMPORAL_CASSANDRA_KEYSPACE ?? 'temporal').trim();
  const rawUsername = environment.TEMPORAL_CASSANDRA_USERNAME;
  const username = rawUsername?.trim();
  const password = environment.TEMPORAL_CASSANDRA_PASSWORD;
  if (contactPoints.length === 0) throw new Error('TEMPORAL_CASSANDRA_CONTACT_POINTS must include a host');
  if (!localDataCenter) throw new Error('TEMPORAL_CASSANDRA_LOCAL_DATACENTER must not be empty');
  if (!/^[a-z][a-z0-9_]*$/.test(keyspace)) {
    throw new Error('TEMPORAL_CASSANDRA_KEYSPACE must be a lowercase Cassandra keyspace name');
  }
  if (rawUsername !== undefined && !username) {
    throw new Error('TEMPORAL_CASSANDRA_USERNAME must not be empty');
  }
  if ((username !== undefined) !== (password !== undefined)) {
    throw new Error('TEMPORAL_CASSANDRA_USERNAME and TEMPORAL_CASSANDRA_PASSWORD must be configured together');
  }
  if (password !== undefined && password.length === 0) {
    throw new Error('TEMPORAL_CASSANDRA_PASSWORD must not be empty');
  }

  const caFile = environment.TEMPORAL_CASSANDRA_TLS_CA_FILE?.trim();
  const certFile = environment.TEMPORAL_CASSANDRA_TLS_CERT_FILE?.trim();
  const keyFile = environment.TEMPORAL_CASSANDRA_TLS_KEY_FILE?.trim();
  if (Boolean(certFile) !== Boolean(keyFile)) {
    throw new Error('TEMPORAL_CASSANDRA_TLS_CERT_FILE and TEMPORAL_CASSANDRA_TLS_KEY_FILE must be configured together');
  }
  const tlsEnabled = booleanSetting(
    environment.TEMPORAL_CASSANDRA_TLS_ENABLED,
    'TEMPORAL_CASSANDRA_TLS_ENABLED',
    Boolean(caFile || certFile || keyFile),
  );
  if (!tlsEnabled && (caFile || certFile || keyFile)) {
    throw new Error('Cassandra TLS files require TEMPORAL_CASSANDRA_TLS_ENABLED=true');
  }
  const tls: TlsConnectionOptions | undefined = tlsEnabled
    ? {
      rejectUnauthorized: true,
      ...(caFile ? { ca: readFileSync(caFile) } : {}),
      ...(certFile ? { cert: readFileSync(certFile), key: readFileSync(keyFile!) } : {}),
    }
    : undefined;

  const port = positiveIntegerSetting(environment.TEMPORAL_CASSANDRA_PORT, 'TEMPORAL_CASSANDRA_PORT', 9042);
  if (port > 65_535) throw new Error('TEMPORAL_CASSANDRA_PORT must be at most 65535');
  return {
    contactPoints,
    localDataCenter,
    keyspace,
    port,
    connectTimeoutMs: positiveIntegerSetting(
      environment.TEMPORAL_CASSANDRA_CONNECT_TIMEOUT_MS, 'TEMPORAL_CASSANDRA_CONNECT_TIMEOUT_MS', 10_000,
    ),
    requestTimeoutMs: positiveIntegerSetting(
      environment.TEMPORAL_CASSANDRA_REQUEST_TIMEOUT_MS, 'TEMPORAL_CASSANDRA_REQUEST_TIMEOUT_MS',
      DEFAULT_CASSANDRA_REQUEST_TIMEOUT_MS,
    ),
    ...(username ? { username, password: password! } : {}),
    ...(tls ? { tls } : {}),
  };
}

export class CassandraConnection {
  private closed = false;

  private constructor(
    private readonly client: Client,
    private readonly consistency: types.consistencies,
    private readonly serialConsistency: types.consistencies,
    readonly keyspace: string,
    readonly requestTimeoutMs: number,
  ) {}

  static async connect(
    config = cassandraConnectionConfigFromEnvironment(),
    options: CassandraConnectionOptions = {},
  ): Promise<CassandraConnection> {
    const clientOptions: ClientOptions = {
      contactPoints: config.contactPoints,
      localDataCenter: config.localDataCenter,
      keyspace: config.keyspace,
      protocolOptions: { port: config.port },
      socketOptions: { connectTimeout: config.connectTimeoutMs, readTimeout: config.requestTimeoutMs },
      encoding: { useBigIntAsLong: true, copyBuffer: true, map: Map, set: Set },
      queryOptions: {
        consistency: types.consistencies.localQuorum,
        readTimeout: config.requestTimeoutMs,
      },
      ...(config.username ? { credentials: { username: config.username, password: config.password! } } : {}),
      ...(config.tls ? { sslOptions: config.tls } : {}),
    };
    const client = new Client(clientOptions);
    try {
      await client.connect();
      const connection = new CassandraConnection(
        client,
        types.consistencies.localQuorum,
        types.consistencies.localSerial,
        config.keyspace,
        config.requestTimeoutMs,
      );
      if (options.initializeHistorySchema) await initializeCassandraHistorySchema(connection);
      if (options.initializeMatchingSchema) await initializeCassandraMatchingSchema(connection);
      if (options.initializeNamespaceSchema) await initializeCassandraNamespaceSchema(connection);
      return connection;
    } catch (error) {
      await client.shutdown().catch(() => undefined);
      throw error;
    }
  }

  execute(query: string, parameters: readonly unknown[] = [], options: QueryOptions = {}): Promise<types.ResultSet> {
    if (this.closed) throw new Error('Cassandra connection is closed');
    return this.client.execute(query, [...parameters], {
      prepare: true,
      consistency: this.consistency,
      ...options,
    });
  }

  batch(statements: readonly CassandraStatement[], options: QueryOptions = {}): Promise<types.ResultSet> {
    if (this.closed) throw new Error('Cassandra connection is closed');
    if (statements.length === 0) throw new Error('A Cassandra batch must contain at least one statement');
    return this.client.batch(statements.map(statement => ({
      query: statement.query,
      params: [...(statement.parameters ?? [])],
    })), {
      prepare: true,
      consistency: this.consistency,
      logged: true,
      ...options,
    });
  }

  conditionalOptions(options: QueryOptions = {}): QueryOptions {
    return {
      consistency: this.consistency,
      serialConsistency: this.serialConsistency,
      ...options,
    };
  }

  async close(): Promise<void> {
    if (this.closed) return;
    this.closed = true;
    await this.client.shutdown();
  }
}
