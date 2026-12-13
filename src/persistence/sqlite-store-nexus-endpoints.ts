/**
 * Persistence of the cluster's Nexus endpoint registry. Updates and deletes are conditional on the
 * stored version.
 */
import type { NexusEndpointRecord } from '../domain.js';
import type { SQLiteEventStoreHost } from './sqlite-store-host.js';

/** Members of the owning store that this component reads; see SQLiteEventStoreHost. */
export type SQLiteNexusEndpointStoreHost = Pick<SQLiteEventStoreHost, 'db'>;

export class SQLiteNexusEndpointStore {
  constructor(private readonly host: SQLiteNexusEndpointStoreHost) {}

  createNexusEndpoint(endpoint: NexusEndpointRecord): boolean {
    return this.host.db.prepare(`INSERT OR IGNORE INTO nexus_endpoints(
      id, name, endpoint_data, version, created_at, updated_at
    ) VALUES (?, ?, ?, ?, ?, ?)`)
      .run(endpoint.id, endpoint.name, Buffer.from(endpoint.endpointData), endpoint.version,
        endpoint.createdAt, endpoint.updatedAt).changes > 0;
  }

  getNexusEndpoint(id: string): NexusEndpointRecord | undefined {
    const row = this.host.db.prepare('SELECT * FROM nexus_endpoints WHERE id = ?').get(id) as {
      id: string;
      name: string;
      endpoint_data: Buffer;
      version: number;
      created_at: number;
      updated_at: number | null;
    } | undefined;
    return row ? {
      id: row.id,
      name: row.name,
      endpointData: new Uint8Array(row.endpoint_data),
      version: row.version,
      createdAt: row.created_at,
      updatedAt: row.updated_at,
    } : undefined;
  }

  getNexusEndpointByName(name: string): NexusEndpointRecord | undefined {
    const row = this.host.db.prepare('SELECT id FROM nexus_endpoints WHERE name = ?').get(name) as { id: string } | undefined;
    return row ? this.getNexusEndpoint(row.id) : undefined;
  }

  listNexusEndpoints(name: string, pageSize: number, offset: number): NexusEndpointRecord[] {
    const rows = (name
      ? this.host.db.prepare(`SELECT * FROM nexus_endpoints WHERE name = ? ORDER BY name, id LIMIT ? OFFSET ?`)
        .all(name, pageSize, offset)
      : this.host.db.prepare(`SELECT * FROM nexus_endpoints ORDER BY name, id LIMIT ? OFFSET ?`)
        .all(pageSize, offset)) as Array<{
          id: string;
          name: string;
          endpoint_data: Buffer;
          version: number;
          created_at: number;
          updated_at: number | null;
        }>;
    return rows.map(row => ({
      id: row.id,
      name: row.name,
      endpointData: new Uint8Array(row.endpoint_data),
      version: row.version,
      createdAt: row.created_at,
      updatedAt: row.updated_at,
    }));
  }

  updateNexusEndpoint(endpoint: NexusEndpointRecord, expectedVersion: number): boolean {
    return this.host.db.prepare(`UPDATE nexus_endpoints SET name = ?, endpoint_data = ?, version = ?, updated_at = ?
      WHERE id = ? AND version = ?`)
      .run(endpoint.name, Buffer.from(endpoint.endpointData), endpoint.version, endpoint.updatedAt,
        endpoint.id, expectedVersion).changes > 0;
  }

  deleteNexusEndpoint(id: string, expectedVersion: number): boolean {
    return this.host.db.prepare('DELETE FROM nexus_endpoints WHERE id = ? AND version = ?')
      .run(id, expectedVersion).changes > 0;
  }
}
