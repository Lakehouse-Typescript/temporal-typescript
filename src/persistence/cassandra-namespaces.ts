import { types } from 'cassandra-driver';
import { compareStringsOrdinal } from '../string-order.js';
import { parseCassandraUuid, cassandraUuidText } from './cassandra-shared.js';
import {
  NamespaceConfigConflictError,
  NamespaceFailoverPendingError,
  NamespaceProgressStoppedError,
  type NamespaceBadBinariesRecord,
  type NamespaceFailoverStatusRecord,
  type NamespaceRecord,
  type NamespaceReplicationConfigRecord,
  type NamespaceRestoreRecord,
  type NewNamespace,
  type WorkflowListCursor,
} from '../domain.js';
import { temporal } from '../temporal-proto.js';
import type { CassandraConnection } from './cassandra.js';
import { cassandraInt64 } from './cassandra-int64.js';
import { isDeletedNamespaceRename } from './deleted-namespace-name.js';

const NAMESPACE_METADATA_READ_CONCURRENCY = 16;

async function mapLimit<T, R>(
  values: readonly T[],
  concurrency: number,
  operation: (value: T) => Promise<R>,
): Promise<R[]> {
  if (!Number.isSafeInteger(concurrency) || concurrency < 1) {
    throw new RangeError('Cassandra namespace metadata read concurrency must be positive');
  }
  const results = new Array<R>(values.length);
  let cursor = 0;
  let failed = false;
  let failure: unknown;
  const worker = async (): Promise<void> => {
    while (!failed) {
      const index = cursor++;
      if (index >= values.length) return;
      try {
        results[index] = await operation(values[index]!);
      } catch (error) {
        if (!failed) failure = error;
        failed = true;
      }
    }
  };
  await Promise.all(Array.from({ length: Math.min(values.length, concurrency) }, () => worker()));
  if (failed) throw failure;
  return results;
}

interface CassandraProtoMessageType {
  encode(value: unknown): { finish(): Uint8Array };
  decode(value: Uint8Array): unknown;
}

interface CassandraProtoRoot {
  addJSON(value: Record<string, unknown>): unknown;
  lookupType(name: string): CassandraProtoMessageType;
  resolveAll(): unknown;
}

const persistenceProtoRoot = temporal as unknown as CassandraProtoRoot;
persistenceProtoRoot.addJSON({
  server: {
    nested: {
      api: {
        nested: {
          persistence: {
            nested: {
              v1: {
                nested: {
                  NamespaceDetail: {
                    fields: {
                      info: { type: 'temporal.server.api.persistence.v1.NamespaceInfo', id: 1 },
                      config: { type: 'temporal.server.api.persistence.v1.NamespaceConfig', id: 2 },
                      replicationConfig: {
                        type: 'temporal.server.api.persistence.v1.NamespaceReplicationConfig',
                        id: 3,
                        protoName: 'replication_config',
                      },
                      configVersion: { type: 'int64', id: 4, protoName: 'config_version' },
                      failoverNotificationVersion: {
                        type: 'int64', id: 5, protoName: 'failover_notification_version',
                      },
                      failoverVersion: { type: 'int64', id: 6, protoName: 'failover_version' },
                      failoverEndTime: { type: 'google.protobuf.Timestamp', id: 7, protoName: 'failover_end_time' },
                    },
                  },
                  NamespaceInfo: {
                    fields: {
                      id: { type: 'string', id: 1 },
                      state: { type: 'temporal.api.enums.v1.NamespaceState', id: 2 },
                      name: { type: 'string', id: 3 },
                      description: { type: 'string', id: 4 },
                      owner: { type: 'string', id: 5 },
                      data: { keyType: 'string', type: 'string', id: 6 },
                      restoreInfo: { type: 'temporal.server.api.persistence.v1.NamespaceRestoreInfo', id: 7, protoName: 'restore_info' },
                    },
                  },
                  NamespaceRestoreInfo: {
                    fields: {
                      restoreId: { type: 'string', id: 1, protoName: 'restore_id' },
                      hostCluster: { type: 'string', id: 2, protoName: 'host_cluster' },
                      state: { type: 'temporal.api.enums.v1.NamespaceRestoreState', id: 3 },
                      startTime: { type: 'google.protobuf.Timestamp', id: 4, protoName: 'start_time' },
                      closeTime: { type: 'google.protobuf.Timestamp', id: 5, protoName: 'close_time' },
                    },
                  },
                  NamespaceConfig: {
                    fields: {
                      retention: { type: 'google.protobuf.Duration', id: 1 },
                      archivalBucket: { type: 'string', id: 2, protoName: 'archival_bucket' },
                      badBinaries: { type: 'temporal.api.namespace.v1.BadBinaries', id: 3, protoName: 'bad_binaries' },
                      historyArchivalState: {
                        type: 'temporal.api.enums.v1.ArchivalState', id: 4, protoName: 'history_archival_state',
                      },
                      historyArchivalUri: { type: 'string', id: 5, protoName: 'history_archival_uri' },
                      visibilityArchivalState: {
                        type: 'temporal.api.enums.v1.ArchivalState', id: 6, protoName: 'visibility_archival_state',
                      },
                      visibilityArchivalUri: { type: 'string', id: 7, protoName: 'visibility_archival_uri' },
                      customSearchAttributeAliases: { keyType: 'string', type: 'string', id: 8, protoName: 'custom_search_attribute_aliases' },
                      workflowRules: {
                        keyType: 'string', type: 'temporal.api.rules.v1.WorkflowRule', id: 9, protoName: 'workflow_rules',
                      },
                    },
                  },
                  NamespaceReplicationConfig: {
                    fields: {
                      activeClusterName: { type: 'string', id: 1, protoName: 'active_cluster_name' },
                      clusters: { rule: 'repeated', type: 'string', id: 2 },
                      state: { type: 'temporal.api.enums.v1.ReplicationState', id: 3 },
                      failoverHistory: {
                        rule: 'repeated',
                        type: 'temporal.server.api.persistence.v1.FailoverStatus',
                        id: 8,
                        protoName: 'failover_history',
                      },
                      clusterReplicationRamps: {
                        keyType: 'string',
                        type: 'temporal.server.api.persistence.v1.NamespaceReplicationRamp',
                        id: 9,
                        protoName: 'cluster_replication_ramps',
                      },
                    },
                  },
                  NamespaceReplicationRamp: {
                    fields: {
                      startTime: { type: 'google.protobuf.Timestamp', id: 1, protoName: 'start_time' },
                      duration: { type: 'google.protobuf.Duration', id: 2 },
                    },
                  },
                  FailoverStatus: {
                    fields: {
                      failoverTime: { type: 'google.protobuf.Timestamp', id: 1, protoName: 'failover_time' },
                      failoverVersion: { type: 'int64', id: 2, protoName: 'failover_version' },
                    },
                  },
                },
              },
            },
          },
        },
      },
    },
  },
});
persistenceProtoRoot.resolveAll();
const NamespaceDetailProto = persistenceProtoRoot.lookupType('server.api.persistence.v1.NamespaceDetail');
const decodedNamespaceDetails = new WeakMap<NamespaceRecord, Record<string, unknown>>();

const NAMESPACE_PARTITION = 0;
const NAMESPACE_METADATA_RECORD_NAME = 'temporal-namespace-metadata';
const NAMESPACE_ENCODING = 'proto3';
const namespaceByIdQuery = 'SELECT name FROM namespaces_by_id WHERE id = ?';
const namespaceByNameQuery = `SELECT id, name, detail, detail_encoding, is_global_namespace, notification_version,
    restore_data, failover_transition
  FROM namespaces WHERE namespaces_partition = ? AND name = ?`;

export interface CassandraNamespaceFailoverTransition {
  id: string;
  origin: 'local' | 'replicated';
  phase: 'fencing' | 'marker-pending' | 'replication-fenced' | 'replication-published';
  previousFailoverVersion: number;
  target: NewNamespace;
  replicationSourceClusterName?: string;
  replicationSnapshotSequence?: number;
}

export interface CassandraNamespaceFailoverState {
  namespace?: NamespaceRecord;
  transition?: CassandraNamespaceFailoverTransition;
}

interface CassandraNamespaceEntry {
  record: NamespaceRecord;
  rowNotificationVersion: bigint;
  restoreData?: string;
  failoverTransition?: CassandraNamespaceFailoverTransition;
}

function stableJson(value: unknown): string {
  if (Array.isArray(value)) return `[${value.map(stableJson).join(',')}]`;
  if (value && typeof value === 'object') {
    const object = value as Record<string, unknown>;
    return `{${Object.keys(object).sort().filter(key => object[key] !== undefined)
      .map(key => `${JSON.stringify(key)}:${stableJson(object[key])}`).join(',')}}`;
  }
  return JSON.stringify(value) ?? 'null';
}

function serializeFailoverTransition(transition: CassandraNamespaceFailoverTransition): string {
  return JSON.stringify(transition);
}

function parseFailoverTransition(value: unknown, namespaceId: string): CassandraNamespaceFailoverTransition | undefined {
  if (value === null || value === undefined) return undefined;
  if (typeof value !== 'string') throw new TypeError(`Cassandra namespace ${namespaceId} failover transition is invalid`);
  let decoded: unknown;
  try {
    decoded = JSON.parse(value) as unknown;
  } catch (error) {
    throw new TypeError(`Cassandra namespace ${namespaceId} failover transition is invalid JSON`, { cause: error });
  }
  if (!decoded || typeof decoded !== 'object' || Array.isArray(decoded)) {
    throw new TypeError(`Cassandra namespace ${namespaceId} failover transition is invalid`);
  }
  const row = decoded as Record<string, unknown>;
  const target = row.target as NewNamespace | undefined;
  const origin = row.origin;
  const previousFailoverVersion = row.previousFailoverVersion;
  const expectedConfigVersion = target?.expectedConfigVersion;
  const targetFailoverVersion = target?.failoverVersion;
  const replicationSnapshotSequence = row.replicationSnapshotSequence;
  const replicationSourceClusterName = row.replicationSourceClusterName;
  const transitionIdPrefix = `v1:${origin}:${namespaceId}:${expectedConfigVersion}:${previousFailoverVersion}:${targetFailoverVersion}`;
  const expectedTransitionId = origin === 'replicated'
    ? `${transitionIdPrefix}:${String(replicationSnapshotSequence)}`
    : transitionIdPrefix;
  const replicationConfig = target?.replicationConfig;
  const hasActiveCluster = Boolean(replicationConfig && Array.isArray(replicationConfig.clusters) &&
    replicationConfig.clusters.some(cluster => Boolean(cluster) &&
      typeof cluster.clusterName === 'string' && cluster.clusterName === replicationConfig.activeClusterName));
  if (row.id === undefined || typeof row.id !== 'string' || !row.id ||
    (origin !== 'local' && origin !== 'replicated') ||
    !['fencing', 'marker-pending', 'replication-fenced', 'replication-published'].includes(String(row.phase)) ||
    typeof previousFailoverVersion !== 'number' || !Number.isSafeInteger(previousFailoverVersion) || previousFailoverVersion < 0 ||
    !target || typeof target !== 'object' || target.id !== namespaceId ||
    typeof expectedConfigVersion !== 'number' || !Number.isSafeInteger(expectedConfigVersion) || expectedConfigVersion < 0 ||
    typeof targetFailoverVersion !== 'number' || !Number.isSafeInteger(targetFailoverVersion) ||
    targetFailoverVersion <= previousFailoverVersion ||
    target.isGlobalNamespace === false ||
    !replicationConfig || typeof replicationConfig.activeClusterName !== 'string' ||
    !replicationConfig.activeClusterName.trim() || !hasActiveCluster ||
    row.id !== expectedTransitionId ||
    origin === 'replicated' && (typeof replicationSourceClusterName !== 'string' ||
      !replicationSourceClusterName.trim() || typeof replicationSnapshotSequence !== 'number' ||
      !Number.isSafeInteger(replicationSnapshotSequence) || replicationSnapshotSequence < 1) ||
    origin === 'local' && row.phase !== 'fencing' && row.phase !== 'marker-pending' ||
    origin === 'replicated' && row.phase !== 'fencing' && row.phase !== 'replication-fenced' &&
      row.phase !== 'replication-published') {
    throw new TypeError(`Cassandra namespace ${namespaceId} failover transition is invalid`);
  }
  return {
    id: row.id,
    origin,
    phase: row.phase as CassandraNamespaceFailoverTransition['phase'],
    previousFailoverVersion,
    target,
    ...(typeof replicationSourceClusterName === 'string' ? { replicationSourceClusterName } : {}),
    ...(typeof replicationSnapshotSequence === 'number' ? { replicationSnapshotSequence } : {}),
  };
}

const namespaceSchemaStatements = [
  `CREATE TABLE IF NOT EXISTS namespaces_by_id (
    id uuid,
    name text,
    PRIMARY KEY (id)
  ) WITH COMPACTION = { 'class': 'org.apache.cassandra.db.compaction.LeveledCompactionStrategy' }`,
  `CREATE TABLE IF NOT EXISTS namespaces (
    namespaces_partition int,
    name text,
    id uuid,
    detail blob,
    detail_encoding text,
    is_global_namespace boolean,
    notification_version bigint,
    restore_data text,
    failover_transition text,
    PRIMARY KEY (namespaces_partition, name)
  ) WITH COMPACTION = { 'class': 'org.apache.cassandra.db.compaction.LeveledCompactionStrategy' }`,
  'ALTER TABLE namespaces ADD IF NOT EXISTS restore_data text',
  'ALTER TABLE namespaces ADD IF NOT EXISTS failover_transition text',
  `CREATE TABLE IF NOT EXISTS ts_namespace_metadata (
    namespace_id uuid,
    created_at bigint,
    PRIMARY KEY (namespace_id)
  )`,
  `CREATE TABLE IF NOT EXISTS ts_namespace_deletion_lifecycle (
    namespace_id uuid,
    original_name text,
    temporary_name text,
    delete_delay_ms bigint,
    resources_deleted boolean,
    delete_after bigint,
    PRIMARY KEY (namespace_id)
  )`,
  `CREATE TABLE IF NOT EXISTS ts_namespace_replication_sequences (
    namespace_id uuid,
    sequence bigint,
    PRIMARY KEY (namespace_id)
  )`,
] as const;

const namespaceColumns: Record<string, Readonly<Record<string, string>>> = {
  namespaces_by_id: { id: 'uuid', name: 'text' },
  namespaces: {
    namespaces_partition: 'int', name: 'text', id: 'uuid', detail: 'blob', detail_encoding: 'text',
    is_global_namespace: 'boolean', notification_version: 'bigint', restore_data: 'text', failover_transition: 'text',
  },
  ts_namespace_metadata: { namespace_id: 'uuid', created_at: 'bigint' },
  ts_namespace_deletion_lifecycle: {
    namespace_id: 'uuid', original_name: 'text', temporary_name: 'text', delete_delay_ms: 'bigint',
    resources_deleted: 'boolean', delete_after: 'bigint',
  },
  ts_namespace_replication_sequences: { namespace_id: 'uuid', sequence: 'bigint' },
};

const namespacePrimaryKeys: Record<string, { partition: string[]; clustering: string[] }> = {
  namespaces_by_id: { partition: ['id'], clustering: [] },
  namespaces: { partition: ['namespaces_partition'], clustering: ['name'] },
  ts_namespace_metadata: { partition: ['namespace_id'], clustering: [] },
  ts_namespace_deletion_lifecycle: { partition: ['namespace_id'], clustering: [] },
  ts_namespace_replication_sequences: { partition: ['namespace_id'], clustering: [] },
};

export interface CassandraNamespaceDeletionLifecycle {
  namespaceId: string;
  originalName: string;
  temporaryName: string;
  deleteDelayMs: number;
  resourcesDeleted: boolean;
  deleteAfter: number | null;
}

function cqlType(type: string): string {
  const normalized = type.toLowerCase().replaceAll(' ', '');
  return normalized === 'varchar' ? 'text' : normalized;
}

/** Creates and verifies Temporal's Cassandra namespace tables and the local creation-time table. */
export async function initializeCassandraNamespaceSchema(connection: CassandraConnection): Promise<void> {
  for (const statement of namespaceSchemaStatements) {
    await connection.execute(statement, [], { prepare: false });
  }
  await verifyCassandraNamespaceSchema(connection);
}

/** Verifies the namespace tables against the Cassandra layout used by Temporal. */
export async function verifyCassandraNamespaceSchema(connection: CassandraConnection): Promise<void> {
  const result = await connection.execute(
    'SELECT table_name, column_name, kind, position, type FROM system_schema.columns WHERE keyspace_name = ?',
    [connection.keyspace],
  );
  const tables = new Map<string, Map<string, { kind: string; position: number; type: string }>>();
  for (const row of result.rows) {
    const tableName = String(row.table_name ?? '');
    const columnName = String(row.column_name ?? '');
    if (!tableName || !columnName) continue;
    const table = tables.get(tableName) ?? new Map();
    table.set(columnName, {
      kind: String(row.kind ?? ''),
      position: Number(row.position),
      type: String(row.type ?? ''),
    });
    tables.set(tableName, table);
  }
  for (const [tableName, expectedColumns] of Object.entries(namespaceColumns)) {
    const actualColumns = tables.get(tableName);
    const missing = Object.keys(expectedColumns).filter(name => !actualColumns?.has(name));
    if (missing.length) {
      throw new Error(`Cassandra keyspace ${connection.keyspace} table ${tableName} is missing columns: ${missing.join(', ')}`);
    }
    for (const [name, expectedType] of Object.entries(expectedColumns)) {
      const actualType = actualColumns!.get(name)!.type;
      if (cqlType(actualType) !== expectedType) {
        throw new Error(`Cassandra keyspace ${connection.keyspace} table ${tableName} column ${name} has type ${actualType}; expected ${expectedType}`);
      }
    }
    const actualPartition = [...actualColumns!.entries()]
      .filter(([, value]) => value.kind === 'partition_key')
      .sort((left, right) => left[1].position - right[1].position)
      .map(([name]) => name);
    const actualClustering = [...actualColumns!.entries()]
      .filter(([, value]) => value.kind === 'clustering')
      .sort((left, right) => left[1].position - right[1].position)
      .map(([name]) => name);
    const expectedKeys = namespacePrimaryKeys[tableName]!;
    if (actualPartition.join('\0') !== expectedKeys.partition.join('\0') ||
      actualClustering.join('\0') !== expectedKeys.clustering.join('\0')) {
      throw new Error(`Cassandra keyspace ${connection.keyspace} table ${tableName} has an incompatible primary key`);
    }
  }
}

export interface CassandraNamespaceStoreOptions {
  localClusterName?: string;
  initialFailoverVersion?: number;
  namespacePartition?: number;
  updateRetries?: number;
}

export class CassandraNamespaceIdConflictError extends Error {
  constructor(readonly id: string, readonly existingName: string, readonly requestedName: string) {
    super(`Cassandra namespace ID ${id} is already assigned to ${existingName}`);
    this.name = 'CassandraNamespaceIdConflictError';
  }
}

export class CassandraNamespaceStore {
  private readonly localClusterName: string;
  private readonly initialFailoverVersion: number;
  private readonly namespacePartition: number;
  private readonly updateRetries: number;
  private pendingFailoverTransitionPageState: Buffer | undefined;
  private pendingFailoverTransitionPage: Array<{ namespaceId: string; transition: CassandraNamespaceFailoverTransition }> = [];
  private pendingFailoverTransitionScanAtEnd = false;

  constructor(private readonly connection: CassandraConnection, options: CassandraNamespaceStoreOptions = {}) {
    this.localClusterName = options.localClusterName ?? 'active';
    this.initialFailoverVersion = options.initialFailoverVersion ?? 1;
    this.namespacePartition = options.namespacePartition ?? NAMESPACE_PARTITION;
    this.updateRetries = options.updateRetries ?? 5;
    positiveInt32(this.namespacePartition, 'namespace partition', true);
    cassandraInt64(this.initialFailoverVersion, 'initial failover version');
    if (this.initialFailoverVersion < 0) throw new RangeError('Cassandra initial failover version must not be negative');
    positiveInt32(this.updateRetries, 'namespace update retries');
    if (!this.localClusterName) throw new TypeError('Cassandra namespace local cluster name must not be empty');
  }

  async deleteNamespace(namespaceId: string, temporaryName: string, deleteDelayMs: number): Promise<boolean> {
    if (!temporaryName.trim()) throw new TypeError('Cassandra deleted namespace name must not be empty');
    if (!Number.isSafeInteger(deleteDelayMs) || deleteDelayMs < 0) {
      throw new RangeError('Cassandra namespace deletion delay must be a non-negative safe integer');
    }
    const id = uuid(namespaceId, 'namespace ID');
    let existing = await this.getNamespaceById(namespaceId);
    if (!existing) return false;
    let lifecycle = await this.getNamespaceDeletionLifecycle(namespaceId);
    if (!lifecycle) {
      lifecycle = await this.createNamespaceDeletionLifecycle({
        namespaceId: existing.id,
        originalName: existing.name,
        temporaryName,
        deleteDelayMs,
        resourcesDeleted: false,
        deleteAfter: null,
      });
    }
    if (existing.state !== 3) {
      if (existing.isGlobalNamespace && existing.replicationConfig.activeClusterName !== this.localClusterName) {
        throw new NamespaceProgressStoppedError(namespaceId, existing.state,
          existing.replicationConfig.activeClusterName, this.localClusterName);
      }
      const updated = await this.updateNamespaceRecord(
        { ...existing, state: 3 }, undefined, existing.state, undefined,
        current => ({ ...current, state: 3, expectedConfigVersion: current.configVersion }),
      );
      if (!updated) {
        existing = await this.getNamespaceById(namespaceId);
        if (!existing || existing.state !== 3) return false;
      }
    }
    await this.renameDeletedNamespace(id, lifecycle);
    return true;
  }

  async listDeletedNamespaces(): Promise<NamespaceRecord[]> {
    const records: NamespaceRecord[] = [];
    let pageState: Buffer | undefined;
    do {
      const page = await this.connection.execute(`SELECT id, name, detail, detail_encoding,
          is_global_namespace FROM namespaces WHERE namespaces_partition = ?`,
      [this.namespacePartition], { fetchSize: 500, ...(pageState ? { pageState } : {}) });
      const pageRecords = await mapLimit(page.rows, NAMESPACE_METADATA_READ_CONCURRENCY, async row => {
        const name = String(row.name ?? '');
        if (!name || name === NAMESPACE_METADATA_RECORD_NAME) return undefined;
        const id = uuidString(row.id, 'namespace ID');
        const record = decodeNamespace(
          bytes(row.detail, 'namespace detail'), String(row.detail_encoding ?? ''),
          id, name, Boolean(row.is_global_namespace),
        );
        if (record.state !== 3) return undefined;
        const createdAt = await this.connection.execute(
          'SELECT created_at FROM ts_namespace_metadata WHERE namespace_id = ?', [types.Uuid.fromString(id)],
        );
        const timestamp = createdAt.rows[0]?.created_at;
        if (timestamp !== undefined && timestamp !== null) {
          record.createdAt = safeNumber(cassandraInt64(timestamp, 'namespace creation time'), 'namespace creation time');
        }
        return record;
      });
      records.push(...pageRecords.filter((record): record is NamespaceRecord => record !== undefined));
      pageState = page.pageState ? Buffer.from(page.pageState, 'hex') : undefined;
    } while (pageState?.length);
    return records.sort((left, right) => compareStringsOrdinal(left.name, right.name));
  }

  async getNamespaceDeletionLifecycle(namespaceId: string): Promise<CassandraNamespaceDeletionLifecycle | undefined> {
    const id = uuid(namespaceId, 'namespace ID');
    const result = await this.connection.execute(`SELECT original_name, temporary_name, delete_delay_ms,
        resources_deleted, delete_after FROM ts_namespace_deletion_lifecycle WHERE namespace_id = ?`, [id]);
    const row = result.rows[0] as Record<string, unknown> | undefined;
    if (!row) return undefined;
    const originalName = stringValue(row.original_name);
    const temporaryName = stringValue(row.temporary_name);
    if (!originalName || !temporaryName || typeof row.resources_deleted !== 'boolean') {
      throw new TypeError('Cassandra namespace deletion lifecycle row is invalid');
    }
    const deleteDelayMs = safeNumber(cassandraInt64(row.delete_delay_ms, 'namespace deletion delay'),
      'namespace deletion delay');
    const deleteAfter = row.delete_after === undefined || row.delete_after === null
      ? null
      : safeNumber(cassandraInt64(row.delete_after, 'namespace deletion deadline'), 'namespace deletion deadline');
    if (deleteDelayMs < 0 || (deleteAfter !== null && deleteAfter < 0)) {
      throw new RangeError('Cassandra namespace deletion lifecycle contains a negative time');
    }
    return {
      namespaceId: id.toString(), originalName, temporaryName, deleteDelayMs,
      resourcesDeleted: row.resources_deleted, deleteAfter,
    };
  }

  async markNamespaceResourcesDeleted(namespaceId: string, deleteAfter: number): Promise<boolean> {
    if (!Number.isSafeInteger(deleteAfter) || deleteAfter < 0) {
      throw new RangeError('Cassandra namespace deletion deadline must be a non-negative safe integer');
    }
    const lifecycle = await this.getNamespaceDeletionLifecycle(namespaceId);
    if (!lifecycle) return false;
    // The lifecycle row is created with IF NOT EXISTS, so every later write to it is a Paxos write
    // too: mixing plain and LWT writes on one row can reorder them.
    const updated = await this.connection.execute(`UPDATE ts_namespace_deletion_lifecycle
      SET resources_deleted = true, delete_after = ? WHERE namespace_id = ? IF EXISTS`, [
      cassandraInt64(deleteAfter, 'namespace deletion deadline'), uuid(namespaceId, 'namespace ID'),
    ], this.connection.conditionalOptions());
    return updated.wasApplied();
  }

  async finalizeNamespaceDeletion(namespaceId: string, now: number): Promise<boolean> {
    if (!Number.isSafeInteger(now) || now < 0) throw new RangeError('Cassandra namespace deletion time is invalid');
    const id = uuid(namespaceId, 'namespace ID');
    const lifecycle = await this.getNamespaceDeletionLifecycle(namespaceId);
    if (!lifecycle?.resourcesDeleted || lifecycle.deleteAfter === null || lifecycle.deleteAfter > now) return false;
    const mapping = await this.connection.execute('SELECT name FROM namespaces_by_id WHERE id = ?', [id]);
    const mappedName = mapping.rows[0]?.name;
    if (typeof mappedName === 'string') await this.deleteIdMapping(namespaceId, mappedName);
    for (const name of new Set([lifecycle.originalName, lifecycle.temporaryName])) {
      await this.connection.execute(`DELETE FROM namespaces
        WHERE namespaces_partition = ? AND name = ? IF id = ?`, [this.namespacePartition, name, id],
      this.connection.conditionalOptions());
    }
    // All three rows are written with lightweight transactions, so they are deleted conditionally.
    for (const table of ['ts_namespace_metadata', 'ts_namespace_deletion_lifecycle', 'ts_namespace_replication_sequences']) {
      await this.connection.execute(`DELETE FROM ${table} WHERE namespace_id = ? IF EXISTS`, [id],
        this.connection.conditionalOptions());
    }
    return true;
  }

  async allocateReplicationSequence(namespaceIdValue: string): Promise<number> {
    const namespaceId = uuid(namespaceIdValue, 'namespace ID');
    for (let attempt = 0; attempt < 128; attempt += 1) {
      const result = await this.connection.execute(`SELECT sequence FROM ts_namespace_replication_sequences
        WHERE namespace_id = ?`, [namespaceId]);
      const currentValue = result.rows[0]?.sequence;
      if (currentValue === undefined || currentValue === null) {
        const inserted = await this.connection.execute(`INSERT INTO ts_namespace_replication_sequences(
            namespace_id, sequence
          ) VALUES (?, 1) IF NOT EXISTS`, [namespaceId], this.connection.conditionalOptions());
        if (inserted.wasApplied()) return 1;
        continue;
      }
      const current = cassandraInt64(currentValue, 'namespace replication sequence');
      if (current < 1n || current >= BigInt(Number.MAX_SAFE_INTEGER)) {
        throw new RangeError('Cassandra namespace replication sequence cannot advance safely');
      }
      const next = current + 1n;
      const updated = await this.connection.execute(`UPDATE ts_namespace_replication_sequences SET sequence = ?
        WHERE namespace_id = ? IF sequence = ?`, [next, namespaceId, current], this.connection.conditionalOptions());
      if (updated.wasApplied()) return Number(next);
    }
    throw new Error(`Cassandra namespace replication sequence for ${namespaceId} changed too often`);
  }

  /** Overwrites the lifecycle row using only conditional writes (the row is LWT-managed). */
  private async replaceNamespaceDeletionLifecycle(lifecycle: CassandraNamespaceDeletionLifecycle): Promise<void> {
    const id = uuid(lifecycle.namespaceId, 'namespace ID');
    const values = [
      lifecycle.originalName, lifecycle.temporaryName,
      cassandraInt64(lifecycle.deleteDelayMs, 'namespace deletion delay'), lifecycle.resourcesDeleted,
      lifecycle.deleteAfter === null ? null : cassandraInt64(lifecycle.deleteAfter, 'namespace deletion deadline'),
    ];
    for (let attempt = 0; attempt < this.updateRetries; attempt += 1) {
      const updated = await this.connection.execute(`UPDATE ts_namespace_deletion_lifecycle
        SET original_name = ?, temporary_name = ?, delete_delay_ms = ?, resources_deleted = ?, delete_after = ?
        WHERE namespace_id = ? IF EXISTS`, [...values, id], this.connection.conditionalOptions());
      if (updated.wasApplied()) return;
      const inserted = await this.connection.execute(`INSERT INTO ts_namespace_deletion_lifecycle(
          original_name, temporary_name, delete_delay_ms, resources_deleted, delete_after, namespace_id
        ) VALUES (?, ?, ?, ?, ?, ?) IF NOT EXISTS`, [...values, id], this.connection.conditionalOptions());
      if (inserted.wasApplied()) return;
    }
    throw new Error(`Cassandra namespace deletion lifecycle for ${lifecycle.namespaceId} changed too often`);
  }

  private async createNamespaceDeletionLifecycle(
    lifecycle: CassandraNamespaceDeletionLifecycle,
  ): Promise<CassandraNamespaceDeletionLifecycle> {
    const id = uuid(lifecycle.namespaceId, 'namespace ID');
    const result = await this.connection.execute(`INSERT INTO ts_namespace_deletion_lifecycle(
        namespace_id, original_name, temporary_name, delete_delay_ms, resources_deleted, delete_after
      ) VALUES (?, ?, ?, ?, ?, ?) IF NOT EXISTS`, [
      id, lifecycle.originalName, lifecycle.temporaryName,
      cassandraInt64(lifecycle.deleteDelayMs, 'namespace deletion delay'),
      lifecycle.resourcesDeleted, null,
    ], this.connection.conditionalOptions());
    if (result.wasApplied()) return lifecycle;
    const existing = await this.getNamespaceDeletionLifecycle(lifecycle.namespaceId);
    if (!existing) throw new Error(`Cassandra namespace deletion lifecycle for ${lifecycle.namespaceId} could not be loaded`);
    return existing;
  }

  private async renameDeletedNamespace(
    id: types.Uuid,
    lifecycle: CassandraNamespaceDeletionLifecycle,
  ): Promise<void> {
    const originalEntry = await this.readNamespaceEntryByName(lifecycle.originalName);
    const temporaryEntry = await this.readNamespaceEntryByName(lifecycle.temporaryName);
    if (temporaryEntry && temporaryEntry.record.id !== id.toString()) {
      throw new Error(`Cassandra temporary namespace name ${lifecycle.temporaryName} is already in use`);
    }
    if (!temporaryEntry) {
      const source = originalEntry?.record.id === id.toString()
        ? originalEntry
        : await this.readNamespaceEntryById(id.toString());
      if (!source) throw new Error(`Cassandra namespace ${id} could not be loaded while completing deletion`);
      const renamed = { ...source.record, state: 3, name: lifecycle.temporaryName };
      const detail = encodeNamespace(renamed, decodedNamespaceDetails.get(source.record));
      const inserted = await this.connection.execute(`INSERT INTO namespaces (
          namespaces_partition, id, name, detail, detail_encoding, is_global_namespace, notification_version, restore_data
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?) IF NOT EXISTS`, [
        this.namespacePartition, id, lifecycle.temporaryName, detail, NAMESPACE_ENCODING,
        renamed.isGlobalNamespace, source.rowNotificationVersion, source.restoreData ?? null,
      ], this.connection.conditionalOptions());
      if (!inserted.wasApplied()) {
        const conflict = await this.readNamespaceEntryByName(lifecycle.temporaryName);
        if (conflict?.record.id !== id.toString()) {
          throw new Error(`Cassandra temporary namespace name ${lifecycle.temporaryName} changed during deletion`);
        }
      }
    }
    const currentMapping = await this.connection.execute('SELECT name FROM namespaces_by_id WHERE id = ?', [id]);
    const currentName = currentMapping.rows[0]?.name;
    if (currentName === lifecycle.originalName) {
      const moved = await this.connection.execute(`UPDATE namespaces_by_id SET name = ?
        WHERE id = ? IF name = ?`, [lifecycle.temporaryName, id, lifecycle.originalName],
      this.connection.conditionalOptions());
      if (!moved.wasApplied()) {
        const latest = await this.connection.execute('SELECT name FROM namespaces_by_id WHERE id = ?', [id]);
        if (latest.rows[0]?.name !== lifecycle.temporaryName) {
          throw new Error(`Cassandra namespace ${id} mapping changed during deletion`);
        }
      }
    } else if (currentName !== lifecycle.temporaryName) {
      throw new Error(`Cassandra namespace ${id} has an unexpected name mapping during deletion`);
    }
    if (lifecycle.originalName !== lifecycle.temporaryName && originalEntry?.record.id === id.toString()) {
      await this.connection.execute(`DELETE FROM namespaces
        WHERE namespaces_partition = ? AND name = ? IF id = ?`,
      [this.namespacePartition, lifecycle.originalName, id], this.connection.conditionalOptions());
    }
  }

  async ensureNamespace(input: NewNamespace): Promise<NamespaceRecord> {
    const existing = await this.getNamespaceByName(input.name);
    if (existing) {
      await this.ensureIdMapping(existing.id, existing.name);
      return existing;
    }

    const record = namespaceFromInput(input, this.localClusterName, this.initialFailoverVersion);
    const id = uuid(record.id, 'namespace ID');
    const detail = encodeNamespace(record);
    const createdAt = cassandraInt64(record.createdAt, 'namespace creation time');
    const mapping = await this.connection.execute(
      'INSERT INTO namespaces_by_id (id, name) VALUES (?, ?) IF NOT EXISTS', [id, record.name],
      this.connection.conditionalOptions(),
    );
    const mappingRow = mapping.rows[0] as Record<string, unknown> | undefined;
    const mappingApplied = mappingRow?.['[applied]'] === true;
    const mappingName = String(mappingRow?.name ?? '');
    if (!mappingApplied && mappingName !== record.name) {
      throw new CassandraNamespaceIdConflictError(record.id, mappingName, record.name);
    }

    await this.connection.execute(
      'INSERT INTO ts_namespace_metadata (namespace_id, created_at) VALUES (?, ?) IF NOT EXISTS',
      [id, createdAt],
      this.connection.conditionalOptions(),
    );
    for (let attempt = 0; attempt < this.updateRetries; attempt++) {
      await this.ensureNamespaceMetadataRecord();
      const notificationVersion = await this.readNamespaceMetadataVersion();
      const nextNotificationVersion = cassandraInt64(notificationVersion + 1n, 'namespace notification version');
      const inserted = await this.connection.batch([
        {
          query: `INSERT INTO namespaces (
              namespaces_partition, id, name, detail, detail_encoding, is_global_namespace, notification_version
            ) VALUES (?, ?, ?, ?, ?, ?, ?) IF NOT EXISTS`,
          parameters: [
            this.namespacePartition, id, record.name, detail, NAMESPACE_ENCODING,
            record.isGlobalNamespace, notificationVersion,
          ],
        },
        {
          query: `UPDATE namespaces SET notification_version = ?
            WHERE namespaces_partition = ? AND name = ? IF notification_version = ?`,
          parameters: [
            nextNotificationVersion, this.namespacePartition, NAMESPACE_METADATA_RECORD_NAME, notificationVersion,
          ],
        },
      ], this.connection.conditionalOptions());
      const insertedRow = inserted.rows[0] as Record<string, unknown> | undefined;
      if (insertedRow?.['[applied]'] === true) return { ...record };
      const conflict = await this.getNamespaceByName(record.name);
      if (conflict) {
        if (conflict.id !== record.id && mappingApplied) {
          await this.deleteIdMapping(record.id, record.name);
          await this.connection.execute('DELETE FROM ts_namespace_metadata WHERE namespace_id = ? IF EXISTS', [id],
            this.connection.conditionalOptions());
        }
        await this.ensureIdMapping(conflict.id, conflict.name);
        return conflict;
      }
    }
    throw new Error(`Cassandra namespace ${record.name} changed during ${this.updateRetries} creation attempts`);
  }

  async updateNamespace(input: NewNamespace): Promise<NamespaceRecord> {
    const updated = await this.updateNamespaceRecord(input);
    if (!updated) throw new Error(`Namespace ${input.name} could not be loaded before update`);
    return updated;
  }

  async stageNamespaceFailoverTransition(
    input: NewNamespace,
    previousFailoverVersion: number,
  ): Promise<CassandraNamespaceFailoverTransition> {
    const targetActiveCluster = input.replicationConfig?.activeClusterName;
    const targetClusters = input.replicationConfig?.clusters;
    if (input.expectedConfigVersion === undefined || input.failoverVersion === undefined ||
      !Number.isSafeInteger(previousFailoverVersion) || previousFailoverVersion < 0 ||
      !Number.isSafeInteger(input.expectedConfigVersion) || input.expectedConfigVersion < 0 ||
      !Number.isSafeInteger(input.failoverVersion) || input.failoverVersion <= previousFailoverVersion ||
      input.isGlobalNamespace === false || !targetActiveCluster?.trim() ||
      !targetClusters?.some(cluster => cluster?.clusterName === targetActiveCluster)) {
      throw new TypeError('Cassandra namespace failover transition has invalid version state');
    }
    const id = uuid(input.id, 'namespace ID').toString();
    const target = { ...input, id };
    const transition: CassandraNamespaceFailoverTransition = {
      id: `v1:local:${id}:${input.expectedConfigVersion}:${previousFailoverVersion}:${input.failoverVersion}`,
      origin: 'local',
      phase: 'fencing',
      previousFailoverVersion,
      target,
    };
    for (let attempt = 0; attempt < this.updateRetries; attempt += 1) {
      const entry = await this.readNamespaceEntryById(id);
      if (!entry) throw new Error(`Namespace ${id} could not be loaded before failover`);
      if (entry.failoverTransition) {
        if (entry.failoverTransition.id === transition.id &&
          stableJson(entry.failoverTransition.target) === stableJson(transition.target)) {
          return entry.failoverTransition;
        }
        throw new NamespaceFailoverPendingError(id);
      }
      if (entry.record.configVersion !== input.expectedConfigVersion) {
        throw new NamespaceConfigConflictError(id, input.expectedConfigVersion, entry.record.configVersion);
      }
      if (!entry.record.isGlobalNamespace) {
        throw new TypeError('Cassandra namespace failover transition requires a global namespace');
      }
      if (entry.record.replicationConfig.activeClusterName !== this.localClusterName) {
        throw new NamespaceProgressStoppedError(id, entry.record.state,
          entry.record.replicationConfig.activeClusterName, this.localClusterName);
      }
      if (entry.record.failoverVersion !== previousFailoverVersion ||
        entry.record.replicationConfig.activeClusterName === target.replicationConfig?.activeClusterName) {
        throw new TypeError('Cassandra namespace failover source changed before transition staging');
      }
      const projected = applyNamespaceUpdate(entry.record, target);
      encodeNamespace(projected, decodedNamespaceDetails.get(entry.record));

      await this.ensureNamespaceMetadataRecord();
      const notificationVersion = await this.readNamespaceMetadataVersion();
      const nextNotificationVersion = cassandraInt64(notificationVersion + 1n, 'namespace notification version');
      const result = await this.connection.batch([
        {
          query: `UPDATE namespaces SET failover_transition = ?, notification_version = ?
            WHERE namespaces_partition = ? AND name = ? IF notification_version = ?`,
          parameters: [serializeFailoverTransition(transition), notificationVersion,
            this.namespacePartition, entry.record.name, entry.rowNotificationVersion],
        },
        {
          query: `UPDATE namespaces SET notification_version = ?
            WHERE namespaces_partition = ? AND name = ? IF notification_version = ?`,
          parameters: [nextNotificationVersion, this.namespacePartition, NAMESPACE_METADATA_RECORD_NAME,
            notificationVersion],
        },
      ], this.connection.conditionalOptions());
      const row = result.rows[0] as Record<string, unknown> | undefined;
      if (row?.['[applied]'] === true) return transition;
    }
    throw new Error(`Cassandra namespace ${id} changed during failover transition staging`);
  }

  async stageReplicatedNamespaceFailoverTransition(
    record: NamespaceRecord,
    previousFailoverVersion: number,
    senderClusterName: string,
    snapshotSequence: number,
  ): Promise<CassandraNamespaceFailoverTransition> {
    validateNamespace(record);
    const id = uuid(record.id, 'namespace ID').toString();
    if (!senderClusterName.trim() || !Number.isSafeInteger(snapshotSequence) || snapshotSequence < 1) {
      throw new TypeError('Cassandra replicated namespace failover identity is invalid');
    }
    const entry = await this.readNamespaceEntryById(id);
    if (!entry) throw new Error(`Namespace ${id} could not be loaded before replicated failover`);
    encodeNamespace(record, decodedNamespaceDetails.get(entry.record));
    const target: NewNamespace = {
      id,
      name: record.name,
      description: record.description,
      ownerEmail: record.ownerEmail,
      retentionSeconds: record.retentionSeconds,
      createdAt: record.createdAt,
      expectedConfigVersion: entry.record.configVersion,
      data: record.data,
      badBinaries: record.badBinaries,
      state: record.state,
      replicationConfig: record.replicationConfig,
      failoverVersion: record.failoverVersion,
      failoverHistory: record.failoverHistory,
      isGlobalNamespace: record.isGlobalNamespace,
      historyArchivalState: record.historyArchivalState,
      historyArchivalUri: record.historyArchivalUri,
      visibilityArchivalState: record.visibilityArchivalState,
      visibilityArchivalUri: record.visibilityArchivalUri,
      ...(record.customSearchAttributeAliases
        ? { customSearchAttributeAliases: record.customSearchAttributeAliases } : {}),
    };
    const transition: CassandraNamespaceFailoverTransition = {
      id: `v1:replicated:${id}:${entry.record.configVersion}:${previousFailoverVersion}:${record.failoverVersion}:${snapshotSequence}`,
      origin: 'replicated',
      phase: 'fencing',
      previousFailoverVersion,
      target,
      replicationSourceClusterName: senderClusterName,
      replicationSnapshotSequence: snapshotSequence,
    };
    if (entry.failoverTransition) {
      if (entry.failoverTransition.id === transition.id &&
        entry.failoverTransition.replicationSourceClusterName === senderClusterName &&
        stableJson(entry.failoverTransition.target) === stableJson(target)) return entry.failoverTransition;
      throw new NamespaceFailoverPendingError(id);
    }
    if (!entry.record.isGlobalNamespace || entry.record.failoverVersion !== previousFailoverVersion ||
      entry.record.replicationConfig.activeClusterName === record.replicationConfig.activeClusterName) {
      throw new NamespaceFailoverPendingError(id);
    }
    await this.ensureNamespaceMetadataRecord();
    const notificationVersion = await this.readNamespaceMetadataVersion();
    const nextNotificationVersion = cassandraInt64(notificationVersion + 1n, 'namespace notification version');
    const result = await this.connection.batch([
      {
        query: `UPDATE namespaces SET failover_transition = ?, notification_version = ?
          WHERE namespaces_partition = ? AND name = ? IF notification_version = ?`,
        parameters: [serializeFailoverTransition(transition), notificationVersion,
          this.namespacePartition, entry.record.name, entry.rowNotificationVersion],
      },
      {
        query: `UPDATE namespaces SET notification_version = ?
          WHERE namespaces_partition = ? AND name = ? IF notification_version = ?`,
        parameters: [nextNotificationVersion, this.namespacePartition, NAMESPACE_METADATA_RECORD_NAME,
          notificationVersion],
      },
    ], this.connection.conditionalOptions());
    const row = result.rows[0] as Record<string, unknown> | undefined;
    if (row?.['[applied]'] === true) return transition;
    const current = await this.readNamespaceEntryById(id);
    if (current?.failoverTransition?.id === transition.id &&
      stableJson(current.failoverTransition.target) === stableJson(target)) return current.failoverTransition;
    throw new NamespaceFailoverPendingError(id);
  }

  async adoptReplicatedNamespaceFailoverSnapshot(
    record: NamespaceRecord,
    senderClusterName: string,
    snapshotSequence: number,
  ): Promise<CassandraNamespaceFailoverTransition> {
    validateNamespace(record);
    if (!senderClusterName.trim() || senderClusterName !== record.replicationConfig.activeClusterName ||
      !Number.isSafeInteger(snapshotSequence) || snapshotSequence < 1) {
      throw new TypeError('Cassandra replicated namespace failover identity is invalid');
    }
    const namespaceId = uuid(record.id, 'namespace ID').toString();
    for (let attempt = 0; attempt < this.updateRetries; attempt += 1) {
      const entry = await this.readNamespaceEntryById(namespaceId);
      const current = entry?.failoverTransition;
      if (!entry || !current || current.origin !== 'replicated' ||
        current.target.failoverVersion !== record.failoverVersion ||
        current.target.replicationConfig?.activeClusterName !== record.replicationConfig.activeClusterName) {
        throw new NamespaceFailoverPendingError(namespaceId);
      }
      encodeNamespace(record, decodedNamespaceDetails.get(entry.record));
      const target: NewNamespace = {
        id: namespaceId,
        name: record.name,
        description: record.description,
        ownerEmail: record.ownerEmail,
        retentionSeconds: record.retentionSeconds,
        createdAt: record.createdAt,
        expectedConfigVersion: entry.record.configVersion,
        data: record.data,
        badBinaries: record.badBinaries,
        state: record.state,
        replicationConfig: record.replicationConfig,
        failoverVersion: record.failoverVersion,
        failoverHistory: record.failoverHistory,
        isGlobalNamespace: record.isGlobalNamespace,
        historyArchivalState: record.historyArchivalState,
        historyArchivalUri: record.historyArchivalUri,
        visibilityArchivalState: record.visibilityArchivalState,
        visibilityArchivalUri: record.visibilityArchivalUri,
        ...(record.customSearchAttributeAliases
          ? { customSearchAttributeAliases: record.customSearchAttributeAliases } : {}),
      };
      const transition: CassandraNamespaceFailoverTransition = {
        ...current,
        id: `v1:replicated:${namespaceId}:${entry.record.configVersion}:${current.previousFailoverVersion}:${record.failoverVersion}:${snapshotSequence}`,
        target,
        replicationSourceClusterName: senderClusterName,
        replicationSnapshotSequence: snapshotSequence,
      };
      if (current.replicationSourceClusterName === senderClusterName &&
        current.replicationSnapshotSequence === snapshotSequence && stableJson(current.target) === stableJson(target)) {
        return current;
      }
      if (current.replicationSourceClusterName === senderClusterName &&
        current.replicationSnapshotSequence !== undefined && snapshotSequence <= current.replicationSnapshotSequence) {
        throw new NamespaceFailoverPendingError(namespaceId);
      }
      await this.ensureNamespaceMetadataRecord();
      const notificationVersion = await this.readNamespaceMetadataVersion();
      const nextNotificationVersion = cassandraInt64(notificationVersion + 1n, 'namespace notification version');
      const result = await this.connection.batch([
        {
          query: `UPDATE namespaces SET failover_transition = ?, notification_version = ?
            WHERE namespaces_partition = ? AND name = ? IF notification_version = ?`,
          parameters: [serializeFailoverTransition(transition), notificationVersion,
            this.namespacePartition, entry.record.name, entry.rowNotificationVersion],
        },
        {
          query: `UPDATE namespaces SET notification_version = ?
            WHERE namespaces_partition = ? AND name = ? IF notification_version = ?`,
          parameters: [nextNotificationVersion, this.namespacePartition, NAMESPACE_METADATA_RECORD_NAME,
            notificationVersion],
        },
      ], this.connection.conditionalOptions());
      const row = result.rows[0] as Record<string, unknown> | undefined;
      if (row?.['[applied]'] === true) return transition;
    }
    throw new NamespaceFailoverPendingError(namespaceId);
  }

  async markReplicatedNamespaceFailoverFenced(
    namespaceId: string,
    transitionId: string,
  ): Promise<CassandraNamespaceFailoverTransition> {
    for (let attempt = 0; attempt < this.updateRetries; attempt += 1) {
      const entry = await this.readNamespaceEntryById(namespaceId);
      const transition = entry?.failoverTransition;
      if (!transition || transition.id !== transitionId || transition.origin !== 'replicated') {
        throw new NamespaceFailoverPendingError(namespaceId);
      }
      if (transition.phase === 'replication-fenced' || transition.phase === 'replication-published') return transition;
      if (transition.phase !== 'fencing') throw new NamespaceFailoverPendingError(namespaceId);
      const nextTransition = { ...transition, phase: 'replication-fenced' as const };
      await this.ensureNamespaceMetadataRecord();
      const notificationVersion = await this.readNamespaceMetadataVersion();
      const nextNotificationVersion = cassandraInt64(notificationVersion + 1n, 'namespace notification version');
      const result = await this.connection.batch([
        {
          query: `UPDATE namespaces SET failover_transition = ?, notification_version = ?
            WHERE namespaces_partition = ? AND name = ? IF notification_version = ?`,
          parameters: [serializeFailoverTransition(nextTransition), notificationVersion,
            this.namespacePartition, entry.record.name, entry.rowNotificationVersion],
        },
        {
          query: `UPDATE namespaces SET notification_version = ?
            WHERE namespaces_partition = ? AND name = ? IF notification_version = ?`,
          parameters: [nextNotificationVersion, this.namespacePartition, NAMESPACE_METADATA_RECORD_NAME,
            notificationVersion],
        },
      ], this.connection.conditionalOptions());
      const row = result.rows[0] as Record<string, unknown> | undefined;
      if (row?.['[applied]'] === true) return nextTransition;
    }
    throw new NamespaceFailoverPendingError(namespaceId);
  }

  async getNamespaceFailoverTransition(namespaceId: string): Promise<CassandraNamespaceFailoverTransition | undefined> {
    return (await this.readNamespaceEntryById(namespaceId))?.failoverTransition;
  }

  async getNamespaceFailoverState(namespaceId: string): Promise<CassandraNamespaceFailoverState> {
    const entry = await this.readNamespaceEntryById(namespaceId);
    return {
      ...(entry ? { namespace: entry.record } : {}),
      ...(entry?.failoverTransition ? { transition: entry.failoverTransition } : {}),
    };
  }

  async publishNamespaceFailoverTransition(namespaceId: string, transitionId: string): Promise<NamespaceRecord> {
    const entry = await this.readNamespaceEntryById(namespaceId);
    if (!entry) throw new Error(`Namespace ${namespaceId} could not be loaded during failover recovery`);
    const transition = entry.failoverTransition;
    if (!transition) {
      const parts = transitionId.split(':');
      const targetVersion = Number(parts[parts.length - 1]);
      if (entry.record.failoverVersion === targetVersion) return entry.record;
      throw new NamespaceFailoverPendingError(namespaceId);
    }
    if (transition.id !== transitionId || transition.origin !== 'local') {
      throw new NamespaceFailoverPendingError(namespaceId);
    }
    if (transition.phase === 'marker-pending') return entry.record;
    const updated = await this.updateNamespaceRecord(
      transition.target, undefined, undefined, undefined, undefined, transition,
    );
    if (!updated) throw new Error(`Namespace ${namespaceId} could not be loaded during failover publication`);
    return updated;
  }

  async clearNamespaceFailoverTransition(namespaceId: string, transitionId: string): Promise<void> {
    for (let attempt = 0; attempt < this.updateRetries; attempt += 1) {
      const entry = await this.readNamespaceEntryById(namespaceId);
      if (!entry?.failoverTransition) return;
      const transition = entry.failoverTransition;
      const canClear = transition.origin === 'local'
        ? transition.phase === 'marker-pending'
        : transition.phase === 'replication-published';
      if (transition.id !== transitionId || !canClear) {
        throw new NamespaceFailoverPendingError(namespaceId);
      }
      await this.ensureNamespaceMetadataRecord();
      const notificationVersion = await this.readNamespaceMetadataVersion();
      const nextNotificationVersion = cassandraInt64(notificationVersion + 1n, 'namespace notification version');
      const result = await this.connection.batch([
        {
          query: `UPDATE namespaces SET failover_transition = null, notification_version = ?
            WHERE namespaces_partition = ? AND name = ? IF notification_version = ? AND failover_transition = ?`,
          parameters: [notificationVersion, this.namespacePartition, entry.record.name,
            entry.rowNotificationVersion, serializeFailoverTransition(transition)],
        },
        {
          query: `UPDATE namespaces SET notification_version = ?
            WHERE namespaces_partition = ? AND name = ? IF notification_version = ?`,
          parameters: [nextNotificationVersion, this.namespacePartition, NAMESPACE_METADATA_RECORD_NAME,
            notificationVersion],
        },
      ], this.connection.conditionalOptions());
      const row = result.rows[0] as Record<string, unknown> | undefined;
      if (row?.['[applied]'] === true) return;
    }
    throw new Error(`Cassandra namespace ${namespaceId} changed during failover transition cleanup`);
  }

  async listPendingNamespaceFailoverTransitions(
    limit = 100,
  ): Promise<Array<{ namespaceId: string; transition: CassandraNamespaceFailoverTransition }>> {
    if (!Number.isSafeInteger(limit) || limit < 1) throw new RangeError('Failover transition page size must be positive');
    const transitions: Array<{ namespaceId: string; transition: CassandraNamespaceFailoverTransition }> = [];
    while (transitions.length < limit) {
      if (this.pendingFailoverTransitionPage.length) {
        const remaining = limit - transitions.length;
        transitions.push(...this.pendingFailoverTransitionPage.splice(0, remaining));
        continue;
      }
      if (this.pendingFailoverTransitionScanAtEnd) {
        this.pendingFailoverTransitionPageState = undefined;
        this.pendingFailoverTransitionScanAtEnd = false;
        break;
      }
      const page = await this.connection.execute(`SELECT id, failover_transition FROM namespaces
          WHERE namespaces_partition = ?`,
      [this.namespacePartition], {
        fetchSize: 500,
        ...(this.pendingFailoverTransitionPageState ? { pageState: this.pendingFailoverTransitionPageState } : {}),
      });
      const pageTransitions: Array<{ namespaceId: string; transition: CassandraNamespaceFailoverTransition }> = [];
      for (const row of page.rows) {
        if (row.id === undefined || row.id === null) continue;
        const namespaceId = uuidString(row.id, 'namespace ID');
        const transition = parseFailoverTransition(row.failover_transition, namespaceId);
        if (!transition) continue;
        pageTransitions.push({ namespaceId, transition });
      }
      this.pendingFailoverTransitionPageState = page.pageState ? Buffer.from(page.pageState, 'hex') : undefined;
      this.pendingFailoverTransitionScanAtEnd = !this.pendingFailoverTransitionPageState?.length;
      this.pendingFailoverTransitionPage.push(...pageTransitions);
      if (page.rows.length === 0 && this.pendingFailoverTransitionScanAtEnd) {
        this.pendingFailoverTransitionPageState = undefined;
        this.pendingFailoverTransitionScanAtEnd = false;
        break;
      }
    }
    if (this.pendingFailoverTransitionPage.length === 0 && this.pendingFailoverTransitionScanAtEnd) {
      this.pendingFailoverTransitionPageState = undefined;
      this.pendingFailoverTransitionScanAtEnd = false;
    }
    return transitions;
  }

  async applyReplicatedNamespace(
    record: NamespaceRecord,
    restoreData?: NamespaceRestoreRecord | null,
    failoverTransitionId?: string,
  ): Promise<NamespaceRecord> {
    validateNamespace(record);
    const id = uuid(record.id, 'namespace ID');
    const serializedRestoreData = restoreData === undefined
      ? undefined
      : restoreData === null ? null : JSON.stringify(validateNamespaceRestoreRecord(restoreData));
    let entry = await this.readNamespaceEntryById(record.id);
    const checkTransition = (current: CassandraNamespaceEntry | undefined): CassandraNamespaceFailoverTransition | undefined => {
      const transition = current?.failoverTransition;
      if (!transition && !failoverTransitionId) return undefined;
      if (!transition || transition.id !== failoverTransitionId || transition.origin !== 'replicated' ||
        transition.phase !== 'replication-fenced' && transition.phase !== 'replication-published') {
        throw new NamespaceFailoverPendingError(record.id);
      }
      return transition;
    };
    checkTransition(entry);
    if (entry && entry.record.name !== record.name) {
      const lifecycle = await this.getNamespaceDeletionLifecycle(record.id);
      if (!lifecycle || record.state !== 3 || !isDeletedNamespaceRename(record.id, entry.record.name, record.name) ||
        lifecycle.originalName !== entry.record.name || lifecycle.temporaryName !== record.name) {
        throw new Error(`Replicated namespace ${record.id} cannot change its Cassandra name mapping`);
      }
      await this.renameDeletedNamespace(id, lifecycle);
      entry = await this.readNamespaceEntryById(record.id);
      if (!entry) throw new Error(`Replicated Cassandra namespace ${record.id} disappeared during rename`);
    }
    if (!entry) {
      const byName = await this.getNamespaceByName(record.name);
      if (byName && byName.id !== record.id) {
        throw new CassandraNamespaceIdConflictError(record.id, byName.name, record.name);
      }
      await this.ensureIdMapping(record.id, record.name);
      await this.connection.execute(
        'INSERT INTO ts_namespace_metadata (namespace_id, created_at) VALUES (?, ?) IF NOT EXISTS',
        [id, cassandraInt64(record.createdAt, 'namespace creation time')],
        this.connection.conditionalOptions(),
      );
      for (let attempt = 0; attempt < this.updateRetries; attempt += 1) {
        await this.ensureNamespaceMetadataRecord();
        const notificationVersion = await this.readNamespaceMetadataVersion();
        const inserted = await this.connection.batch([
          {
            query: `INSERT INTO namespaces (
                namespaces_partition, id, name, detail, detail_encoding, is_global_namespace, notification_version, restore_data
              ) VALUES (?, ?, ?, ?, ?, ?, ?, ?) IF NOT EXISTS`,
            parameters: [this.namespacePartition, id, record.name, encodeNamespace(record),
              NAMESPACE_ENCODING, record.isGlobalNamespace, notificationVersion, serializedRestoreData ?? null],
          },
          {
            query: `UPDATE namespaces SET notification_version = ?
              WHERE namespaces_partition = ? AND name = ? IF notification_version = ?`,
            parameters: [cassandraInt64(notificationVersion + 1n, 'namespace notification version'),
              this.namespacePartition, NAMESPACE_METADATA_RECORD_NAME, notificationVersion],
          },
        ], this.connection.conditionalOptions());
        const result = inserted.rows[0] as Record<string, unknown> | undefined;
        if (result?.['[applied]'] === true) return { ...record };
        entry = await this.readNamespaceEntryById(record.id);
        if (entry?.record.name === record.name) break;
      }
    }

    for (let attempt = 0; attempt < this.updateRetries; attempt += 1) {
      entry ??= await this.readNamespaceEntryById(record.id);
      if (!entry) continue;
      const transition = checkTransition(entry);
      if (entry.record.id !== record.id || entry.record.name !== record.name) {
        throw new Error(`Replicated namespace ${record.id} changed its Cassandra identity`);
      }
      await this.ensureNamespaceMetadataRecord();
      const notificationVersion = await this.readNamespaceMetadataVersion();
      const nextRestoreData = serializedRestoreData === undefined
        ? entry.restoreData ?? null
        : serializedRestoreData;
      const nextFailoverTransition = transition
        ? serializeFailoverTransition({ ...transition, phase: 'replication-published' })
        : null;
      const result = await this.connection.batch([
        {
          query: `UPDATE namespaces
            SET detail = ?, detail_encoding = ?, is_global_namespace = ?, notification_version = ?, restore_data = ?,
              failover_transition = ?
            WHERE namespaces_partition = ? AND name = ? IF notification_version = ?`,
          parameters: [encodeNamespace(record, decodedNamespaceDetails.get(entry.record)), NAMESPACE_ENCODING,
            record.isGlobalNamespace, notificationVersion, nextRestoreData, nextFailoverTransition,
            this.namespacePartition, record.name,
            entry.rowNotificationVersion],
        },
        {
          query: `UPDATE namespaces SET notification_version = ?
            WHERE namespaces_partition = ? AND name = ? IF notification_version = ?`,
          parameters: [cassandraInt64(notificationVersion + 1n, 'namespace notification version'),
            this.namespacePartition, NAMESPACE_METADATA_RECORD_NAME, notificationVersion],
        },
      ], this.connection.conditionalOptions());
      const applied = result.rows[0] as Record<string, unknown> | undefined;
      if (applied?.['[applied]'] === true) return { ...record };
      entry = undefined;
    }
    throw new Error(`Replicated Cassandra namespace ${record.id} changed during application`);
  }

  async applyReplicatedNamespaceSnapshot(
    record: NamespaceRecord,
    lifecycleValue: unknown,
    failoverTransitionId?: string,
    validateOnly = false,
  ): Promise<NamespaceRecord> {
    validateNamespace(record);
    const namespaceId = uuid(record.id, 'namespace ID').toString();
    const existing = await this.readNamespaceEntryById(namespaceId);
    const transition = existing?.failoverTransition;
    if ((transition || failoverTransitionId) && (!transition || transition.id !== failoverTransitionId ||
      transition.origin !== 'replicated' || transition.phase !== 'replication-fenced' &&
        transition.phase !== 'replication-published' && !(validateOnly && transition.phase === 'fencing'))) {
      throw new NamespaceFailoverPendingError(namespaceId);
    }
    const existingLifecycle = await this.getNamespaceDeletionLifecycle(namespaceId);
    let lifecycleRow: Record<string, unknown> | undefined;
    if (lifecycleValue !== undefined && lifecycleValue !== null) {
      if (typeof lifecycleValue !== 'object' || Array.isArray(lifecycleValue)) {
        throw new TypeError('Cassandra replicated namespace lifecycle must be an object');
      }
      lifecycleRow = lifecycleValue as Record<string, unknown>;
      const lifecycleNamespaceId = Object.prototype.hasOwnProperty.call(lifecycleRow, 'namespace_id')
        ? lifecycleRow.namespace_id
        : lifecycleRow.namespaceId;
      if (lifecycleNamespaceId !== undefined && uuidString(lifecycleNamespaceId, 'namespace lifecycle ID') !== namespaceId) {
        throw new TypeError('Cassandra replicated namespace lifecycle key does not match its namespace');
      }
    }
    const previousLifecycle = lifecycleRow ? existingLifecycle : undefined;

    const read = (snakeName: string, camelName: string): unknown => {
      if (!lifecycleRow) return undefined;
      if (Object.prototype.hasOwnProperty.call(lifecycleRow, snakeName)) return lifecycleRow[snakeName];
      if (Object.prototype.hasOwnProperty.call(lifecycleRow, camelName)) return lifecycleRow[camelName];
      return undefined;
    };
    const readInteger = (value: unknown, field: string, fallback: number): number => {
      if (value === undefined) return fallback;
      const parsed = Number(value);
      if (!Number.isSafeInteger(parsed) || parsed < 0) {
        throw new RangeError(`Cassandra replicated namespace ${field} is invalid`);
      }
      return parsed;
    };
    const readBoolean = (value: unknown, field: string, fallback: boolean): boolean => {
      if (value === undefined) return fallback;
      if (value === true || value === 1 || value === '1') return true;
      if (value === false || value === 0 || value === '0') return false;
      throw new TypeError(`Cassandra replicated namespace ${field} is invalid`);
    };

    const deleteDelayMs = readInteger(
      read('delete_delay_ms', 'deleteDelayMs'), 'deletion delay', previousLifecycle?.deleteDelayMs ?? 0,
    );
    const resourcesDeleted = readBoolean(
      read('resources_deleted', 'resourcesDeleted'), 'resource deletion state', previousLifecycle?.resourcesDeleted ?? false,
    );
    const deleteAfterValue = read('delete_after', 'deleteAfter');
    const deleteAfter = deleteAfterValue === undefined
      ? previousLifecycle?.deleteAfter ?? null
      : deleteAfterValue === null ? null : readInteger(deleteAfterValue, 'deletion deadline', 0);
    const deletionInProgress = record.state === 3 || deleteAfter !== null || deleteDelayMs > 0 || resourcesDeleted;
    if (deletionInProgress && record.state !== 3) {
      throw new TypeError('Cassandra replicated namespace lifecycle requires a deleted namespace');
    }
    const restoreJsonValue = read('restore_data_json', 'restoreDataJson');
    const restoreValue = restoreJsonValue === undefined
      ? read('restore_data', 'restoreData')
      : restoreJsonValue;
    let restoreData: NamespaceRestoreRecord | null = null;
    if (restoreValue !== undefined && restoreValue !== null) {
      let decoded: unknown = restoreValue;
      if (typeof restoreValue === 'string') {
        try {
          decoded = JSON.parse(restoreValue) as unknown;
        } catch (error) {
          throw new TypeError('Cassandra replicated namespace restore metadata is invalid JSON', { cause: error });
        }
      }
      restoreData = validateNamespaceRestoreRecord(decoded);
    }

    if (validateOnly) {
      encodeNamespace(record, existing ? decodedNamespaceDetails.get(existing.record) : undefined);
      return record;
    }

    if (deletionInProgress) {
      const providedOriginalName = read('original_name', 'originalName');
      const providedTemporaryName = read('temporary_name', 'temporaryName');
      const lifecycle: CassandraNamespaceDeletionLifecycle = {
        namespaceId,
        originalName: typeof providedOriginalName === 'string' && providedOriginalName
          ? providedOriginalName
          : existingLifecycle?.originalName ?? existing?.record.name ?? record.name,
        temporaryName: typeof providedTemporaryName === 'string' && providedTemporaryName
          ? providedTemporaryName
          : record.state === 3 ? record.name : existingLifecycle?.temporaryName ?? record.name,
        deleteDelayMs,
        resourcesDeleted,
        deleteAfter,
      };
      if (lifecycle.temporaryName !== record.name && record.state === 3) {
        throw new TypeError('Cassandra replicated namespace tombstone name does not match its lifecycle');
      }
      await this.replaceNamespaceDeletionLifecycle(lifecycle);
    } else {
      await this.connection.execute('DELETE FROM ts_namespace_deletion_lifecycle WHERE namespace_id = ? IF EXISTS', [
        uuid(namespaceId, 'namespace ID'),
      ], this.connection.conditionalOptions());
    }
    return this.applyReplicatedNamespace(record, restoreData, failoverTransitionId);
  }

  private async updateNamespaceRecord(
    input: NewNamespace,
    restore?: NamespaceRestoreRecord | null,
    expectedState?: number,
    expectedRestore?: (Pick<NamespaceRestoreRecord, 'runId' | 'state'> &
      Partial<Pick<NamespaceRestoreRecord, 'processedExecutionCount'>>) | null,
    updateFromCurrent?: (current: NamespaceRecord) => NewNamespace,
    failoverTransition?: CassandraNamespaceFailoverTransition,
  ): Promise<NamespaceRecord | undefined> {
    for (let attempt = 0; attempt < this.updateRetries; attempt++) {
      const entry = await this.readNamespaceEntryById(input.id);
      if (!entry) return undefined;
      const { record: existing, rowNotificationVersion, restoreData } = entry;
      if (entry.failoverTransition?.id !== failoverTransition?.id ||
        (failoverTransition !== undefined && (entry.failoverTransition?.origin !== 'local' ||
          entry.failoverTransition?.phase !== 'fencing'))) {
        throw new NamespaceFailoverPendingError(input.id);
      }
      const update = updateFromCurrent?.(existing) ?? input;
      if (update.expectedConfigVersion !== undefined && update.expectedConfigVersion !== existing.configVersion) {
        throw new NamespaceConfigConflictError(input.id, update.expectedConfigVersion, existing.configVersion);
      }
      if (expectedState !== undefined && existing.state !== expectedState) return undefined;
      if (expectedRestore !== undefined) {
        const currentRestore = restoreData
          ? validateNamespaceRestoreRecord(JSON.parse(restoreData) as unknown)
          : undefined;
        if (expectedRestore === null ? currentRestore !== undefined
          : currentRestore?.runId !== expectedRestore.runId || currentRestore?.state !== expectedRestore.state ||
            expectedRestore.processedExecutionCount !== undefined &&
              currentRestore?.processedExecutionCount !== expectedRestore.processedExecutionCount) {
          return undefined;
        }
      }
      if (existing.isGlobalNamespace && existing.replicationConfig.activeClusterName !== this.localClusterName) {
        throw new NamespaceProgressStoppedError(input.id, existing.state,
          existing.replicationConfig.activeClusterName, this.localClusterName);
      }
      const next = applyNamespaceUpdate(existing, update);
      const encoded = encodeNamespace(next, decodedNamespaceDetails.get(existing));
      const nextRestoreData = restore === undefined
        ? restoreData ?? null
        : restore === null ? null : JSON.stringify(validateNamespaceRestoreRecord(restore));
      const nextFailoverTransition = failoverTransition
        ? serializeFailoverTransition({ ...failoverTransition, phase: 'marker-pending' })
        : null;
      await this.ensureNamespaceMetadataRecord();
      const notificationVersion = await this.readNamespaceMetadataVersion();
      const nextNotificationVersion = cassandraInt64(notificationVersion + 1n, 'namespace notification version');
      const result = await this.connection.batch([
        {
          query: `UPDATE namespaces
            SET detail = ?, detail_encoding = ?, is_global_namespace = ?, notification_version = ?, restore_data = ?,
              failover_transition = ?
            WHERE namespaces_partition = ? AND name = ? IF notification_version = ?`,
          parameters: [
            encoded, NAMESPACE_ENCODING, next.isGlobalNamespace, notificationVersion, nextRestoreData,
            nextFailoverTransition,
            this.namespacePartition, existing.name, rowNotificationVersion,
          ],
        },
        {
          query: `UPDATE namespaces SET notification_version = ?
            WHERE namespaces_partition = ? AND name = ? IF notification_version = ?`,
          parameters: [
            nextNotificationVersion,
            this.namespacePartition, NAMESPACE_METADATA_RECORD_NAME, notificationVersion,
          ],
        },
      ], this.connection.conditionalOptions());
      const row = result.rows[0] as Record<string, unknown> | undefined;
      if (row?.['[applied]'] === true) return next;
    }
    throw new Error(`Cassandra namespace ${input.name} changed during ${this.updateRetries} update attempts`);
  }

  async softDeleteNamespace(namespaceId: string): Promise<boolean> {
    for (let attempt = 0; attempt < this.updateRetries; attempt += 1) {
      const entry = await this.readNamespaceEntryById(namespaceId);
      const existing = entry?.record;
      if (!existing || existing.state === 3) return false;
      if (existing.isGlobalNamespace && existing.replicationConfig.activeClusterName !== this.localClusterName) {
        throw new NamespaceProgressStoppedError(namespaceId, existing.state,
          existing.replicationConfig.activeClusterName, this.localClusterName);
      }
      const currentRestore = entry.restoreData
        ? validateNamespaceRestoreRecord(JSON.parse(entry.restoreData) as unknown)
        : undefined;
      const failedRestore = currentRestore?.state === temporal.api.enums.v1.NamespaceRestoreState.NAMESPACE_RESTORE_STATE_RUNNING
        ? {
          ...currentRestore,
          state: temporal.api.enums.v1.NamespaceRestoreState.NAMESPACE_RESTORE_STATE_FAILED,
          closeTime: Date.now(),
        }
        : undefined;
      const expectedRestore = currentRestore
        ? { runId: currentRestore.runId, state: currentRestore.state }
        : null;
      if (existing.state === 4 && !failedRestore) return true;
      const updated = await this.updateNamespaceRecord(
        { ...existing, state: 4 }, failedRestore, existing.state, expectedRestore,
        current => ({ ...current, state: 4, expectedConfigVersion: current.configVersion }),
      );
      if (updated) return true;
    }
    return (await this.getNamespaceById(namespaceId))?.state === 4;
  }

  async restoreNamespace(
    namespaceId: string,
    restore: NamespaceRestoreRecord,
    expectedRestore?: Pick<NamespaceRestoreRecord, 'runId' | 'state'> | null,
  ): Promise<boolean> {
    const checkedRestore = validateNamespaceRestoreRecord(restore);
    const existing = await this.getNamespaceById(namespaceId);
    if (!existing || existing.state !== 1 && existing.state !== 4) return false;
    if (expectedRestore !== undefined && existing.state !== 1) return false;
    if (existing.isGlobalNamespace && existing.replicationConfig.activeClusterName !== this.localClusterName) {
      throw new NamespaceProgressStoppedError(namespaceId, existing.state,
        existing.replicationConfig.activeClusterName, this.localClusterName);
    }
    if (existing.state === 1 && expectedRestore === undefined) return false;
    const updated = await this.updateNamespaceRecord(
      { ...existing, state: 1 }, checkedRestore, existing.state, existing.state === 1 ? expectedRestore : undefined,
      current => ({ ...current, state: 1, expectedConfigVersion: current.configVersion }),
    );
    return updated !== undefined;
  }

  async getNamespaceRestore(namespaceId: string): Promise<NamespaceRestoreRecord | undefined> {
    const entry = await this.readNamespaceEntryById(namespaceId);
    if (!entry?.restoreData) return undefined;
    let value: unknown;
    try {
      value = JSON.parse(entry.restoreData) as unknown;
    } catch (error) {
      throw new TypeError('Cassandra namespace restore metadata is invalid JSON', { cause: error });
    }
    return validateNamespaceRestoreRecord(value as NamespaceRestoreRecord);
  }

  async updateNamespaceRestore(
    namespaceId: string,
    expectedRunId: string,
    restore: NamespaceRestoreRecord,
  ): Promise<boolean> {
    const checkedRestore = validateNamespaceRestoreRecord(restore);
    if (checkedRestore.runId !== expectedRunId) return false;
    const namespace = await this.getNamespaceById(namespaceId);
    if (!namespace) return false;
    const currentRestore = await this.getNamespaceRestore(namespaceId);
    if (!currentRestore || currentRestore.runId !== expectedRunId ||
      currentRestore.state !== temporal.api.enums.v1.NamespaceRestoreState.NAMESPACE_RESTORE_STATE_RUNNING ||
      checkedRestore.processedExecutionCount < currentRestore.processedExecutionCount) return false;
    const updated = await this.updateNamespaceRecord(namespace, checkedRestore, 1, {
      runId: expectedRunId,
      state: temporal.api.enums.v1.NamespaceRestoreState.NAMESPACE_RESTORE_STATE_RUNNING,
      processedExecutionCount: currentRestore.processedExecutionCount,
    }, current => ({ ...current, expectedConfigVersion: current.configVersion }));
    return updated !== undefined;
  }

  async assertNamespaceCanProgress(namespaceId: string): Promise<void> {
    const namespace = await this.getNamespaceById(namespaceId);
    if (!namespace) throw new Error(`Namespace ${namespaceId} was not found`);
    if (namespace.state !== 1 && namespace.state !== 2) {
      throw new NamespaceProgressStoppedError(namespaceId, namespace.state);
    }
    if (namespace.replicationConfig.activeClusterName !== this.localClusterName) {
      throw new NamespaceProgressStoppedError(
        namespaceId,
        namespace.state,
        namespace.replicationConfig.activeClusterName,
        this.localClusterName,
      );
    }
  }

  async getNamespaceById(namespaceId: string): Promise<NamespaceRecord | undefined> {
    return (await this.readNamespaceEntryById(namespaceId))?.record;
  }

  private async readNamespaceEntryById(
    namespaceId: string,
  ): Promise<CassandraNamespaceEntry | undefined> {
    const id = uuid(namespaceId, 'namespace ID');
    const result = await this.connection.execute(namespaceByIdQuery, [id]);
    const name = result.rows[0]?.name;
    if (name === undefined || name === null) return undefined;
    return this.readNamespaceEntryByName(String(name), id.toString());
  }

  async getNamespaceByName(name: string): Promise<NamespaceRecord | undefined> {
    return (await this.readNamespaceEntryByName(name))?.record;
  }

  private async readNamespaceEntryByName(
    name: string,
    expectedId?: string,
  ): Promise<CassandraNamespaceEntry | undefined> {
    if (!name) throw new TypeError('Cassandra namespace name must not be empty');
    if (name === NAMESPACE_METADATA_RECORD_NAME) return undefined;
    const result = await this.connection.execute(namespaceByNameQuery, [this.namespacePartition, name]);
    const row = result.rows[0] as Record<string, unknown> | undefined;
    if (!row) return undefined;
    const id = uuidString(row.id, 'namespace ID');
    if (expectedId && id !== expectedId) {
      throw new Error(`Cassandra namespace ID mapping ${expectedId} points to inconsistent namespace ${name}`);
    }
    const detail = bytes(row.detail, 'namespace detail');
    const encoding = String(row.detail_encoding ?? '');
    const decoded = decodeNamespace(detail, encoding, id, name, Boolean(row.is_global_namespace));
    const createdAt = await this.connection.execute(
      'SELECT created_at FROM ts_namespace_metadata WHERE namespace_id = ?', [types.Uuid.fromString(id)],
    );
    const timestamp = createdAt.rows[0]?.created_at;
    if (timestamp !== undefined && timestamp !== null) {
      decoded.createdAt = safeNumber(cassandraInt64(timestamp, 'namespace creation time'), 'namespace creation time');
    }
    const failoverTransition = parseFailoverTransition(row.failover_transition, id);
    return {
      record: decoded,
      rowNotificationVersion: cassandraInt64(row.notification_version ?? 0, 'namespace row notification version'),
      ...(typeof row.restore_data === 'string' ? { restoreData: row.restore_data } : {}),
      ...(failoverTransition ? { failoverTransition } : {}),
    };
  }

  private async ensureNamespaceMetadataRecord(): Promise<void> {
    await this.connection.execute(`INSERT INTO namespaces (
        namespaces_partition, name, is_global_namespace, notification_version
      ) VALUES (?, ?, false, 0) IF NOT EXISTS`, [this.namespacePartition, NAMESPACE_METADATA_RECORD_NAME],
    this.connection.conditionalOptions());
  }

  private async readNamespaceMetadataVersion(): Promise<bigint> {
    const result = await this.connection.execute(`SELECT notification_version FROM namespaces
      WHERE namespaces_partition = ? AND name = ?`, [this.namespacePartition, NAMESPACE_METADATA_RECORD_NAME]);
    const version = result.rows[0]?.notification_version;
    if (version === undefined || version === null) {
      throw new Error('Cassandra namespace metadata notification row could not be loaded');
    }
    return cassandraInt64(version, 'namespace metadata notification version');
  }

  async listNamespaces(): Promise<NamespaceRecord[]> {
    const records: NamespaceRecord[] = [];
    let pageState: Buffer | undefined;
    do {
      const page = await this.connection.execute(`SELECT id, name, detail, detail_encoding,
          is_global_namespace FROM namespaces WHERE namespaces_partition = ?`,
      [this.namespacePartition], { fetchSize: 500, ...(pageState ? { pageState } : {}) });
      const pageRecords = await mapLimit(page.rows, NAMESPACE_METADATA_READ_CONCURRENCY, async row => {
        const name = String(row.name ?? '');
        if (!name || name === 'temporal-namespace-metadata') return undefined;
        const id = uuidString(row.id, 'namespace ID');
        const record = decodeNamespace(
          bytes(row.detail, 'namespace detail'), String(row.detail_encoding ?? ''),
          id, name, Boolean(row.is_global_namespace),
        );
        const createdAt = await this.connection.execute(
          'SELECT created_at FROM ts_namespace_metadata WHERE namespace_id = ?', [types.Uuid.fromString(id)],
        );
        const timestamp = createdAt.rows[0]?.created_at;
        if (timestamp !== undefined && timestamp !== null) {
          record.createdAt = safeNumber(cassandraInt64(timestamp, 'namespace creation time'), 'namespace creation time');
        }
        return record.state !== 3 ? record : undefined;
      });
      records.push(...pageRecords.filter((record): record is NamespaceRecord => record !== undefined));
      pageState = page.pageState ? Buffer.from(page.pageState, 'hex') : undefined;
    } while (pageState?.length);
    return records.sort((left, right) => compareStringsOrdinal(left.name, right.name));
  }

  async listNamespaceReplicationTargetsPage(
    afterName: string,
    pageSize: number,
  ): Promise<{
    namespaces: Array<Pick<NamespaceRecord, 'id' | 'name' | 'isGlobalNamespace' | 'replicationConfig'>>;
    cursor: string;
    hasMore: boolean;
  }> {
    if (!Number.isSafeInteger(pageSize) || pageSize < 1 || pageSize > 500) {
      throw new TypeError('Cassandra namespace page size must be an integer between 1 and 500');
    }
    const result = await this.connection.execute(`SELECT id, name, detail, detail_encoding, is_global_namespace
      FROM namespaces WHERE namespaces_partition = ? AND name > ? LIMIT ?`,
    [this.namespacePartition, afterName, pageSize + 1], { fetchSize: pageSize + 1 });
    const rows = result.rows.slice(0, pageSize);
    const namespaces: Array<Pick<NamespaceRecord, 'id' | 'name' | 'isGlobalNamespace' | 'replicationConfig'>> = [];
    for (const row of rows) {
      const name = String(row.name ?? '');
      if (!name || name === NAMESPACE_METADATA_RECORD_NAME) continue;
      const id = uuidString(row.id, 'namespace ID');
      const record = decodeNamespace(
        bytes(row.detail, 'namespace detail'), String(row.detail_encoding ?? ''),
        id, name, Boolean(row.is_global_namespace),
      );
      if (record.state === 3) continue;
      namespaces.push({
        id: record.id,
        name: record.name,
        isGlobalNamespace: record.isGlobalNamespace,
        replicationConfig: record.replicationConfig,
      });
    }
    const lastRowName = rows[rows.length - 1]?.name;
    return {
      namespaces,
      cursor: lastRowName === undefined ? afterName : String(lastRowName),
      hasMore: result.rows.length > pageSize,
    };
  }

  private async ensureIdMapping(idValue: string, name: string): Promise<void> {
    const id = uuid(idValue, 'namespace ID');
    const result = await this.connection.execute(
      'INSERT INTO namespaces_by_id (id, name) VALUES (?, ?) IF NOT EXISTS', [id, name],
      this.connection.conditionalOptions(),
    );
    const row = result.rows[0] as Record<string, unknown> | undefined;
    if (row?.['[applied]'] === true) return;
    const existingName = String(row?.name ?? '');
    if (existingName !== name) throw new CassandraNamespaceIdConflictError(id.toString(), existingName, name);
  }

  private async deleteIdMapping(idValue: string, name: string): Promise<void> {
    const id = uuid(idValue, 'namespace ID');
    await this.connection.execute('DELETE FROM namespaces_by_id WHERE id = ? IF name = ?', [id, name],
      this.connection.conditionalOptions());
  }
}

function namespaceFromInput(
  input: NewNamespace,
  localClusterName: string,
  initialFailoverVersion: number,
): NamespaceRecord {
  const replicationConfig = input.replicationConfig ?? {
    activeClusterName: localClusterName,
    clusters: [{ clusterName: localClusterName }],
  };
  const record: NamespaceRecord = {
    id: uuid(input.id, 'namespace ID').toString(),
    name: input.name,
    description: input.description,
    ownerEmail: input.ownerEmail,
    retentionSeconds: input.retentionSeconds,
    configVersion: 1,
    state: input.state ?? 1,
    createdAt: input.createdAt,
    data: input.data ?? {},
    replicationConfig,
    failoverVersion: input.failoverVersion ?? initialFailoverVersion,
    failoverHistory: input.failoverHistory ?? [],
    isGlobalNamespace: input.isGlobalNamespace ?? false,
    historyArchivalState: input.historyArchivalState ?? 0,
    historyArchivalUri: input.historyArchivalUri ?? '',
    visibilityArchivalState: input.visibilityArchivalState ?? 0,
    visibilityArchivalUri: input.visibilityArchivalUri ?? '',
    customSearchAttributeAliases: input.customSearchAttributeAliases ?? {},
    badBinaries: input.badBinaries ?? {},
  };
  validateNamespace(record);
  return record;
}

function applyNamespaceUpdate(existing: NamespaceRecord, input: NewNamespace): NamespaceRecord {
  const record: NamespaceRecord = {
    ...existing,
    description: input.description,
    ownerEmail: input.ownerEmail,
    retentionSeconds: input.retentionSeconds,
    configVersion: existing.configVersion + 1,
    state: input.state ?? 1,
    data: input.data ?? {},
    replicationConfig: input.replicationConfig ?? existing.replicationConfig,
    failoverVersion: input.failoverVersion ?? existing.failoverVersion,
    failoverHistory: input.failoverHistory ?? existing.failoverHistory,
    isGlobalNamespace: input.isGlobalNamespace ?? existing.isGlobalNamespace,
    historyArchivalState: input.historyArchivalState ?? existing.historyArchivalState,
    historyArchivalUri: input.historyArchivalUri ?? existing.historyArchivalUri,
    visibilityArchivalState: input.visibilityArchivalState ?? existing.visibilityArchivalState,
    visibilityArchivalUri: input.visibilityArchivalUri ?? existing.visibilityArchivalUri,
    customSearchAttributeAliases: input.customSearchAttributeAliases ?? existing.customSearchAttributeAliases ?? {},
    badBinaries: input.badBinaries ?? existing.badBinaries,
  };
  validateNamespace(record);
  return record;
}

function encodeNamespace(
  record: NamespaceRecord,
  previous?: Record<string, unknown>,
): Uint8Array {
  const previousInfo = optionalObject(previous?.info);
  const previousConfig = optionalObject(previous?.config);
  const previousReplicationConfig = optionalObject(previous?.replicationConfig);
  const failoverHistory = record.failoverHistory.map((status, index) => ({
    failoverTime: timestampFromMilliseconds(status.failoverTime, `failover history ${index} time`),
    failoverVersion: cassandraInt64(status.failoverVersion, `failover history ${index} version`).toString(),
  }));
  return NamespaceDetailProto.encode({
    ...previous,
    info: {
      ...previousInfo,
      id: record.id,
      name: record.name,
      description: record.description,
      owner: record.ownerEmail,
      state: positiveInt32(record.state, 'namespace state', true),
      data: record.data,
    },
    config: {
      ...previousConfig,
      retention: durationFromSeconds(record.retentionSeconds),
      badBinaries: {
        binaries: Object.fromEntries(Object.entries(record.badBinaries).map(([checksum, info]) => [checksum, {
          reason: info.reason,
          operator: info.operator,
          ...(info.createTime === null ? {} : {
            createTime: timestampFromMilliseconds(info.createTime, `bad binary ${checksum} create time`),
          }),
        }])),
      },
      historyArchivalState: positiveInt32(record.historyArchivalState, 'history archival state', true),
      historyArchivalUri: record.historyArchivalUri,
      visibilityArchivalState: positiveInt32(record.visibilityArchivalState, 'visibility archival state', true),
      visibilityArchivalUri: record.visibilityArchivalUri,
      customSearchAttributeAliases: record.customSearchAttributeAliases ?? {},
    },
    replicationConfig: {
      ...previousReplicationConfig,
      activeClusterName: record.replicationConfig.activeClusterName,
      clusters: record.replicationConfig.clusters.map(cluster => cluster.clusterName),
      failoverHistory,
    },
    configVersion: cassandraInt64(record.configVersion, 'namespace config version').toString(),
    failoverVersion: cassandraInt64(record.failoverVersion, 'namespace failover version').toString(),
  }).finish();
}

function decodeNamespace(
  data: Uint8Array,
  encoding: string,
  rowId: string,
  rowName: string,
  isGlobalNamespace: boolean,
): NamespaceRecord {
  if (encoding !== NAMESPACE_ENCODING) {
    throw new Error(`Cassandra namespace ${rowName} uses unsupported detail encoding ${encoding || '(empty)'}`);
  }
  const decoded = NamespaceDetailProto.decode(data) as Record<string, unknown>;
  const info = object(decoded.info, 'namespace info');
  const config = object(decoded.config, 'namespace config');
  const replication = object(decoded.replicationConfig, 'namespace replication config');
  const storedId = typeof info.id === 'string' && info.id ? uuidString(info.id, 'detail namespace ID') : rowId;
  const storedName = typeof info.name === 'string' && info.name ? info.name : rowName;
  if (storedId !== rowId || storedName !== rowName) {
    throw new Error(`Cassandra namespace row ${rowName} has inconsistent identity in its detail blob`);
  }
  const retention = config.retention === undefined
    ? { seconds: 0, nanos: 0 }
    : object(config.retention, 'namespace retention');
  const failoverStatuses = Array.isArray(replication.failoverHistory) ? replication.failoverHistory : [];
  const result: NamespaceRecord = {
    id: rowId,
    name: rowName,
    description: stringValue(info.description),
    ownerEmail: stringValue(info.owner),
    retentionSeconds: safeNumber(cassandraInt64(retention.seconds ?? 0, 'namespace retention'), 'namespace retention') +
      Number(retention.nanos ?? 0) / 1_000_000_000,
    configVersion: safeNumber(cassandraInt64(decoded.configVersion ?? 0, 'namespace config version'), 'namespace config version'),
    state: Number(info.state ?? 0),
    createdAt: 0,
    data: stringMap(info.data),
    badBinaries: decodeBadBinaries(config.badBinaries),
    replicationConfig: replicationConfig(replication),
    failoverVersion: safeNumber(cassandraInt64(decoded.failoverVersion ?? 0, 'namespace failover version'), 'namespace failover version'),
    failoverHistory: failoverStatuses.map((status, index) => decodeFailoverStatus(status, index)),
    isGlobalNamespace,
    historyArchivalState: Number(config.historyArchivalState ?? 0),
    historyArchivalUri: stringValue(config.historyArchivalUri),
    visibilityArchivalState: Number(config.visibilityArchivalState ?? 0),
    visibilityArchivalUri: stringValue(config.visibilityArchivalUri),
    customSearchAttributeAliases: stringMap(config.customSearchAttributeAliases),
  };
  decodedNamespaceDetails.set(result, decoded);
  validateNamespace(result);
  return result;
}

function decodeFailoverStatus(value: unknown, index: number): NamespaceFailoverStatusRecord {
  const status = object(value, `namespace failover history ${index}`);
  const time = object(status.failoverTime, `namespace failover history ${index} time`);
  const seconds = cassandraInt64(time.seconds ?? 0, `namespace failover history ${index} seconds`);
  const nanos = Number(time.nanos ?? 0);
  if (!Number.isInteger(nanos) || nanos < 0 || nanos >= 1_000_000_000) {
    throw new RangeError(`Cassandra namespace failover history ${index} has invalid timestamp nanos`);
  }
  const milliseconds = seconds * 1000n + BigInt(Math.floor(nanos / 1_000_000));
  return {
    failoverTime: safeNumber(milliseconds, `namespace failover history ${index} time`),
    failoverVersion: safeNumber(
      cassandraInt64(status.failoverVersion ?? 0, `namespace failover history ${index} version`),
      `namespace failover history ${index} version`,
    ),
  };
}

function replicationConfig(value: Record<string, unknown>): NamespaceReplicationConfigRecord {
  const clusters = Array.isArray(value.clusters) ? value.clusters : [];
  return {
    activeClusterName: stringValue(value.activeClusterName),
    clusters: clusters.map((cluster, index) => {
      if (typeof cluster !== 'string') throw new TypeError(`Cassandra namespace cluster ${index} must be a string`);
      return { clusterName: cluster };
    }),
  };
}

function timestampFromMilliseconds(value: number, field: string): { seconds: string; nanos: number } {
  if (!Number.isSafeInteger(value)) throw new RangeError(`Cassandra ${field} must be safe integer milliseconds`);
  const milliseconds = BigInt(value);
  let seconds = milliseconds / 1000n;
  let remainder = milliseconds % 1000n;
  if (remainder < 0n) {
    seconds -= 1n;
    remainder += 1000n;
  }
  if (seconds < -62_135_596_800n || seconds > 253_402_300_799n) {
    throw new RangeError(`Cassandra ${field} is outside the protobuf Timestamp range`);
  }
  return { seconds: seconds.toString(), nanos: Number(remainder) * 1_000_000 };
}

function decodeBadBinaries(value: unknown): NamespaceBadBinariesRecord {
  if (value === undefined || value === null) return {};
  const badBinaries = object(value, 'namespace bad binaries');
  if (badBinaries.binaries === undefined || badBinaries.binaries === null) return {};
  const binaries = object(badBinaries.binaries, 'namespace bad binary map');
  return Object.fromEntries(Object.entries(binaries).map(([checksum, value]) => {
    const info = object(value, `namespace bad binary ${checksum}`);
    let createTime: number | null = null;
    if (info.createTime !== undefined && info.createTime !== null) {
      const time = object(info.createTime, `namespace bad binary ${checksum} create time`);
      const seconds = cassandraInt64(time.seconds ?? 0, `bad binary ${checksum} create time seconds`);
      const nanos = Number(time.nanos ?? 0);
      if (!Number.isInteger(nanos) || nanos < 0 || nanos > 999_999_999) {
        throw new RangeError(`Cassandra bad binary ${checksum} create time nanos are invalid`);
      }
      createTime = safeNumber(seconds * 1000n + BigInt(Math.floor(nanos / 1_000_000)),
        `bad binary ${checksum} create time`);
    }
    return [checksum, {
      reason: stringValue(info.reason),
      operator: stringValue(info.operator),
      createTime,
    }];
  }));
}

function durationFromSeconds(value: number): { seconds: string; nanos: number } {
  if (!Number.isFinite(value) || value < 0) throw new RangeError('Cassandra namespace retention must be non-negative');
  let seconds = Math.floor(value);
  let nanos = Math.round((value - seconds) * 1_000_000_000);
  if (nanos === 1_000_000_000) {
    seconds++;
    nanos = 0;
  }
  const secondsValue = cassandraInt64(seconds, 'namespace retention seconds');
  if (secondsValue > 315_576_000_000n) {
    throw new RangeError('Cassandra namespace retention exceeds the protobuf Duration range');
  }
  return { seconds: secondsValue.toString(), nanos };
}

function validateNamespace(record: NamespaceRecord): void {
  if (typeof record.name !== 'string' || !record.name) throw new TypeError('Cassandra namespace name must not be empty');
  if (record.name === NAMESPACE_METADATA_RECORD_NAME) throw new TypeError('Cassandra namespace name is reserved');
  if (typeof record.description !== 'string') throw new TypeError('Cassandra namespace description must be a string');
  if (typeof record.ownerEmail !== 'string') throw new TypeError('Cassandra namespace owner email must be a string');
  uuid(record.id, 'namespace ID');
  positiveInt32(record.state, 'namespace state', true);
  positiveInt32(record.historyArchivalState, 'history archival state', true);
  positiveInt32(record.visibilityArchivalState, 'visibility archival state', true);
  cassandraInt64(record.configVersion, 'namespace config version');
  if (record.configVersion < 0) throw new RangeError('Cassandra namespace config version must not be negative');
  cassandraInt64(record.failoverVersion, 'namespace failover version');
  if (!Number.isFinite(record.retentionSeconds) || record.retentionSeconds < 0) {
    throw new RangeError('Cassandra namespace retention must be a non-negative finite duration');
  }
  durationFromSeconds(record.retentionSeconds);
  if (!Number.isSafeInteger(record.createdAt) || record.createdAt < 0) {
    throw new RangeError('Cassandra namespace creation time must be non-negative safe integer milliseconds');
  }
  if (!record.replicationConfig.activeClusterName || record.replicationConfig.clusters.length === 0) {
    throw new TypeError('Cassandra namespace replication config requires an active cluster and at least one cluster');
  }
  if (!record.replicationConfig.clusters.some(cluster => cluster.clusterName === record.replicationConfig.activeClusterName)) {
    throw new TypeError('Cassandra namespace active cluster must be in the replication cluster list');
  }
  for (const value of Object.values(record.data)) {
    if (typeof value !== 'string') throw new TypeError('Cassandra namespace data values must be strings');
  }
  for (const [checksum, info] of Object.entries(record.badBinaries)) {
    if (!checksum || typeof info.reason !== 'string' || typeof info.operator !== 'string' ||
      info.createTime !== null && (!Number.isSafeInteger(info.createTime) || info.createTime < 0)) {
      throw new TypeError('Cassandra namespace bad binary entries are invalid');
    }
  }
  record.failoverHistory.forEach((status, index) => {
    if (!Number.isSafeInteger(status.failoverTime)) throw new RangeError(`Cassandra namespace failover history ${index} time must be safe integer milliseconds`);
    cassandraInt64(status.failoverVersion, `namespace failover history ${index} version`);
  });
}

function validateNamespaceRestoreRecord(value: unknown): NamespaceRestoreRecord {
  if (!value || typeof value !== 'object' || Array.isArray(value)) {
    throw new TypeError('Cassandra namespace restore metadata must be an object');
  }
  const record = value as Partial<NamespaceRestoreRecord>;
  if (!Number.isSafeInteger(record.state) || record.state! < 0 ||
    typeof record.hostCluster !== 'string' ||
    !Number.isSafeInteger(record.startTime) || record.startTime! < 0 ||
    record.closeTime !== null && (!Number.isSafeInteger(record.closeTime) || record.closeTime! < 0) ||
    typeof record.runId !== 'string' ||
    !Number.isSafeInteger(record.totalExecutionCount) || record.totalExecutionCount! < 0 ||
    !Number.isSafeInteger(record.processedExecutionCount) || record.processedExecutionCount! < 0) {
    throw new TypeError('Cassandra namespace restore metadata contains invalid fields');
  }
  const cursor = record.executionCursor as WorkflowListCursor | undefined;
  if (cursor !== undefined && (!cursor || !Array.isArray(cursor.sortValues) ||
    cursor.sortValues.some(value => value !== null && typeof value !== 'string' && typeof value !== 'boolean' &&
      (typeof value !== 'number' || !Number.isFinite(value))))) {
    throw new TypeError('Cassandra namespace restore execution cursor is invalid');
  }
  const chasmArchetypeIds = record.chasmArchetypeIds;
  if (chasmArchetypeIds !== undefined && (!Array.isArray(chasmArchetypeIds) ||
    chasmArchetypeIds.some((id, index) => !Number.isSafeInteger(id) || id <= 0 || id > 0xffff_ffff ||
      index > 0 && id <= chasmArchetypeIds[index - 1]!))) {
    throw new TypeError('Cassandra namespace restore CHASM archetypes are invalid');
  }
  const chasmArchetypeIndex = record.chasmArchetypeIndex;
  const chasmExecutionOffset = record.chasmExecutionOffset;
  const chasmExecutionCursor = record.chasmExecutionCursor;
  if (chasmExecutionCursor !== undefined && (!chasmExecutionCursor ||
    typeof chasmExecutionCursor.businessId !== 'string' || !chasmExecutionCursor.businessId ||
    typeof chasmExecutionCursor.runId !== 'string' || !chasmExecutionCursor.runId ||
    !Number.isSafeInteger(chasmExecutionCursor.historyShardId) ||
    chasmExecutionCursor.historyShardId! < 1 || chasmExecutionCursor.historyShardId! > 2_147_483_647)) {
    throw new TypeError('Cassandra namespace restore CHASM execution cursor is invalid');
  }
  if ((chasmArchetypeIndex === undefined) !==
      (chasmExecutionOffset === undefined && chasmExecutionCursor === undefined) ||
    chasmExecutionOffset !== undefined && chasmExecutionCursor !== undefined ||
    chasmArchetypeIndex !== undefined && (!Number.isSafeInteger(chasmArchetypeIndex) || chasmArchetypeIndex < 0 ||
      chasmArchetypeIds === undefined || chasmArchetypeIndex > chasmArchetypeIds.length ||
      chasmExecutionOffset !== undefined && (!Number.isSafeInteger(chasmExecutionOffset) || chasmExecutionOffset < 0) ||
      cursor !== undefined)) {
    throw new TypeError('Cassandra namespace restore CHASM cursor is invalid');
  }
  return {
    state: record.state!,
    hostCluster: record.hostCluster,
    startTime: record.startTime!,
    closeTime: record.closeTime!,
    runId: record.runId,
    totalExecutionCount: record.totalExecutionCount!,
    processedExecutionCount: record.processedExecutionCount!,
    ...(cursor === undefined ? {} : { executionCursor: { sortValues: [...cursor.sortValues] } }),
    ...(chasmArchetypeIds === undefined ? {} : { chasmArchetypeIds: [...chasmArchetypeIds] }),
    ...(chasmArchetypeIndex === undefined ? {} : { chasmArchetypeIndex }),
    ...(chasmExecutionOffset === undefined ? {} : { chasmExecutionOffset }),
    ...(chasmExecutionCursor === undefined ? {} : { chasmExecutionCursor: { ...chasmExecutionCursor } }),
  };
}

function stringMap(value: unknown): Record<string, string> {
  if (value === undefined || value === null) return {};
  const entries: Array<[string, unknown]> = value instanceof Map
    ? [...value.entries()]
    : typeof value === 'object' ? Object.entries(value) : [];
  const result = Object.create(null) as Record<string, string>;
  for (const [key, entry] of entries) {
    if (typeof entry !== 'string') throw new TypeError(`Cassandra namespace data value for ${key} must be a string`);
    result[key] = entry;
  }
  return result;
}

function object(value: unknown, field: string): Record<string, unknown> {
  if (!value || typeof value !== 'object') throw new TypeError(`Cassandra ${field} must be a protobuf message`);
  return value as Record<string, unknown>;
}

function optionalObject(value: unknown): Record<string, unknown> {
  return value && typeof value === 'object' ? value as Record<string, unknown> : {};
}

function bytes(value: unknown, field: string): Uint8Array {
  if (value instanceof Uint8Array) return value;
  throw new TypeError(`Cassandra ${field} must be a byte array`);
}

function uuid(value: string, field: string): types.Uuid {
  return parseCassandraUuid(value, `Cassandra ${field} must be a UUID`);
}

function uuidString(value: unknown, field: string): string {
  return cassandraUuidText(value, `Cassandra ${field} must be a UUID`);
}

function positiveInt32(value: number, field: string, allowZero = false): number {
  if (!Number.isInteger(value) || value < (allowZero ? 0 : 1) || value > 2_147_483_647) {
    throw new RangeError(`Cassandra ${field} must be a ${allowZero ? 'non-negative' : 'positive'} int32`);
  }
  return value;
}

function safeNumber(value: bigint, field: string): number {
  const number = Number(value);
  if (!Number.isSafeInteger(number)) throw new RangeError(`Cassandra ${field} exceeds JavaScript's safe integer range`);
  return number;
}

function stringValue(value: unknown): string {
  return typeof value === 'string' ? value : '';
}
