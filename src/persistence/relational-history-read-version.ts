import type { WorkflowKey } from '../domain.js';
import type { Pool, PoolClient } from 'pg';

interface HistoryReadVersionRow {
  next_event_id: string | number;
  source_cluster_name: string | null;
  failover_version: string | number | null;
  snapshot_sequence: string | number | null;
}

function historyReadVersionSql(parameters: readonly string[]): string {
  return `SELECT e.next_event_id, r.source_cluster_name, r.failover_version, r.snapshot_sequence
    FROM workflow_executions e LEFT JOIN replication_snapshot_receipts r
      ON r.namespace_id = e.namespace_id AND r.workflow_id = e.workflow_id AND r.run_id = e.run_id
    WHERE e.namespace_id = ${parameters[0]} AND e.workflow_id = ${parameters[1]} AND e.run_id = ${parameters[2]}`;
}

export const sqliteHistoryReadVersionSql = historyReadVersionSql(['?', '?', '?']);
const postgresHistoryReadVersionSql = historyReadVersionSql(['$1', '$2', '$3']);

/** A replication receipt changes when a snapshot replaces History, even at the same event count. */
export function relationalHistoryReadVersion(row: HistoryReadVersionRow | undefined): string | undefined {
  const nextEventId = Number(row?.next_event_id);
  if (!row || !Number.isSafeInteger(nextEventId) || nextEventId < 1) return undefined;
  const branch = row.source_cluster_name === null ? '0' : Buffer.from(JSON.stringify([
    row.source_cluster_name, String(row.failover_version), String(row.snapshot_sequence),
  ])).toString('hex');
  return `${branch}:${nextEventId - 1}`;
}

export async function postgresWorkflowHistoryReadVersion(
  client: Pick<Pool, 'query'> | PoolClient,
  key: WorkflowKey,
): Promise<string | undefined> {
  const result = await client.query<HistoryReadVersionRow>(postgresHistoryReadVersionSql,
    [key.namespaceId, key.workflowId, key.runId]);
  return relationalHistoryReadVersion(result.rows[0]);
}
