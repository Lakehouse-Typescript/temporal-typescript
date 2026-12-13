/**
 * Persistence of the cluster's Nexus endpoint registry.
 *
 * Invariants: single-statement writes on the pool; updates and deletes are conditional on the
 * stored version, so a stale writer changes nothing.
 */
import type { NexusEndpointRecord } from '../domain.js';
import { numberValue } from './postgres-history-rows.js';
import type { PostgresHistoryStoreHost } from './postgres-history-store-host.js';

export interface NexusEndpointRow {
  id: string;
  name: string;
  endpoint_data: Buffer;
  version: string | number;
  created_at: string | number;
  updated_at: string | number | null;
}

export function nexusEndpointRecord(row: NexusEndpointRow): NexusEndpointRecord {
  return {
    id: row.id,
    name: row.name,
    endpointData: new Uint8Array(row.endpoint_data),
    version: Number(row.version),
    createdAt: Number(row.created_at),
    updatedAt: numberValue(row.updated_at),
  };
}

/** Members of the owning store that this component reads; see PostgresHistoryStoreHost. */
export type PostgresNexusEndpointStoreHost = Pick<PostgresHistoryStoreHost, 'pool' | 'assertStarted'>;

export class PostgresNexusEndpointStore {
  constructor(private readonly host: PostgresNexusEndpointStoreHost) {}

  async createNexusEndpoint(endpoint: NexusEndpointRecord): Promise<boolean> {
    this.host.assertStarted();
    const result = await this.host.pool.query(`INSERT INTO nexus_endpoints(
        id, name, endpoint_data, version, created_at, updated_at
      ) VALUES ($1, $2, $3, $4, $5, $6) ON CONFLICT DO NOTHING`, [
      endpoint.id,
      endpoint.name,
      Buffer.from(endpoint.endpointData),
      endpoint.version,
      endpoint.createdAt,
      endpoint.updatedAt,
    ]);
    return result.rowCount === 1;
  }

  async getNexusEndpoint(id: string): Promise<NexusEndpointRecord | undefined> {
    this.host.assertStarted();
    const result = await this.host.pool.query<NexusEndpointRow>('SELECT * FROM nexus_endpoints WHERE id = $1', [id]);
    return result.rows[0] ? nexusEndpointRecord(result.rows[0]) : undefined;
  }

  async getNexusEndpointByName(name: string): Promise<NexusEndpointRecord | undefined> {
    this.host.assertStarted();
    const result = await this.host.pool.query<NexusEndpointRow>('SELECT * FROM nexus_endpoints WHERE name = $1', [name]);
    return result.rows[0] ? nexusEndpointRecord(result.rows[0]) : undefined;
  }

  async listNexusEndpoints(name: string, pageSize: number, offset: number): Promise<NexusEndpointRecord[]> {
    this.host.assertStarted();
    const result = await this.host.pool.query<NexusEndpointRow>(`SELECT * FROM nexus_endpoints
      WHERE $1::text IS NULL OR name = $1 ORDER BY name, id LIMIT $2 OFFSET $3`, [name || null, pageSize, offset]);
    return result.rows.map(nexusEndpointRecord);
  }

  async updateNexusEndpoint(endpoint: NexusEndpointRecord, expectedVersion: number): Promise<boolean> {
    this.host.assertStarted();
    const result = await this.host.pool.query(`UPDATE nexus_endpoints
      SET name = $1, endpoint_data = $2, version = $3, updated_at = $4
      WHERE id = $5 AND version = $6`, [
      endpoint.name,
      Buffer.from(endpoint.endpointData),
      endpoint.version,
      endpoint.updatedAt,
      endpoint.id,
      expectedVersion,
    ]);
    return result.rowCount === 1;
  }

  async deleteNexusEndpoint(id: string, expectedVersion: number): Promise<boolean> {
    this.host.assertStarted();
    const result = await this.host.pool.query('DELETE FROM nexus_endpoints WHERE id = $1 AND version = $2', [id, expectedVersion]);
    return result.rowCount === 1;
  }
}
