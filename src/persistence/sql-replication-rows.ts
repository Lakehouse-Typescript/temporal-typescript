import { isValidCustomSearchAttributeDefinition } from '../search-attributes.js';

/**
 * Replication row helpers shared, character for character, by the PostgreSQL (and MySQL) History
 * store and the SQLite store: the namespace-scoped tables that a namespace replication snapshot
 * carries, and the decoding of replicated rows, in which binary values travel as base64 in a
 * __temporalBase64 property. Encoding differs per dialect and stays in each store. Pure functions
 * with no database access.
 */
export function isRecord(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === 'object' && !Array.isArray(value);
}

export function decodeReplicationRow(value: unknown): Record<string, unknown> {
  if (!isRecord(value)) throw new Error('Replication row must be an object');
  return Object.fromEntries(Object.entries(value).map(([key, entry]) => {
    if (isRecord(entry) && typeof entry.__temporalBase64 === 'string') {
      const encoded = entry.__temporalBase64;
      const bytes = Buffer.from(encoded, 'base64');
      if (bytes.toString('base64') !== encoded) {
        throw new TypeError(`Replication row field ${key} contains noncanonical base64`);
      }
      return [key, bytes];
    }
    return [key, entry];
  }));
}

export function validateReplicatedCustomSearchAttributeRow(row: Record<string, unknown>): void {
  const name = row.attribute_name;
  const type = row.attribute_type;
  if (typeof name !== 'string' || typeof type !== 'number' || !isValidCustomSearchAttributeDefinition(name, type)) {
    throw new TypeError('Replication snapshot contains an invalid custom Search Attribute');
  }
}

export function validateReplicatedClusterSearchAttributes(value: unknown):
  { attributes: Record<string, number>; conflictVersion: number } | undefined {
  if (value === undefined || value === null) return undefined;
  if (!isRecord(value)) throw new TypeError('Replication snapshot cluster Search Attributes must be an object');
  if (!isRecord(value.attributes)) {
    throw new TypeError('Replication snapshot cluster Search Attributes must contain an attribute object');
  }
  const conflictVersion = value.conflictVersion;
  if (typeof conflictVersion !== 'number' || !Number.isSafeInteger(conflictVersion) || conflictVersion < 0) {
    throw new TypeError('Replicated cluster Search Attributes conflict version is invalid');
  }
  const entries: Array<[string, number]> = [];
  for (const [name, type] of Object.entries(value.attributes)) {
    if (typeof type !== 'number' || !isValidCustomSearchAttributeDefinition(name, type)) {
      throw new TypeError('Replicated cluster Search Attributes contain an invalid entry');
    }
    entries.push([name, type]);
  }
  return { attributes: Object.fromEntries(entries), conflictVersion };
}

export function decodeWorkflowHistoryBatches(
  value: unknown,
  key: { namespaceId: string; workflowId: string; runId: string },
  eventCount: number,
): Array<Record<string, unknown>> {
  if (!Number.isSafeInteger(eventCount) || eventCount < 0) {
    throw new Error('Workflow replication snapshot has an invalid history length');
  }
  if (value === undefined) {
    return Array.from({ length: eventCount }, (_, index) => ({
      namespace_id: key.namespaceId,
      workflow_id: key.workflowId,
      run_id: key.runId,
      first_event_id: index + 1,
      last_event_id: index + 1,
    }));
  }
  if (!Array.isArray(value)) throw new Error('Workflow replication snapshot has invalid history batches');
  const batches = value.map(decodeReplicationRow);
  let expectedEventId = 1;
  for (const batch of batches) {
    const firstEventId = Number(batch.first_event_id);
    const lastEventId = Number(batch.last_event_id);
    if ((batch.namespace_id !== undefined && batch.namespace_id !== key.namespaceId) ||
      (batch.workflow_id !== undefined && batch.workflow_id !== key.workflowId) ||
      (batch.run_id !== undefined && batch.run_id !== key.runId) ||
      !Number.isSafeInteger(firstEventId) || !Number.isSafeInteger(lastEventId) ||
      firstEventId !== expectedEventId || lastEventId < firstEventId || lastEventId > eventCount) {
      throw new Error('Workflow replication snapshot has invalid history batch boundaries');
    }
    batch.namespace_id = key.namespaceId;
    batch.workflow_id = key.workflowId;
    batch.run_id = key.runId;
    expectedEventId = lastEventId + 1;
  }
  if (expectedEventId !== eventCount + 1) {
    throw new Error('Workflow replication snapshot history batches are incomplete');
  }
  return batches;
}

export const namespaceReplicationTableSpecs = [
  { property: 'customSearchAttributes', table: 'custom_search_attributes', primaryKey: ['namespace_id', 'attribute_name'] },
  { property: 'schedules', table: 'schedules', primaryKey: ['namespace_id', 'schedule_id'] },
  { property: 'batchOperations', table: 'batch_operations', primaryKey: ['namespace_id', 'job_id'] },
  { property: 'workerDeployments', table: 'worker_deployments', primaryKey: ['namespace_id', 'deployment_name'] },
  { property: 'workerDeploymentVersions', table: 'worker_deployment_versions', primaryKey: ['namespace_id', 'deployment_name', 'build_id'] },
  { property: 'taskQueueConfigs', table: 'task_queue_configs', primaryKey: ['namespace_id', 'task_queue', 'task_queue_type'] },
  { property: 'workerConfigs', table: 'worker_configs', primaryKey: ['namespace_id', 'resource_id', 'worker_instance_key'] },
  { property: 'workerBuildIdCompatibility', table: 'worker_build_id_compatibility', primaryKey: ['namespace_id', 'task_queue'] },
  { property: 'workerVersioningRules', table: 'worker_versioning_rules', primaryKey: ['namespace_id', 'task_queue'] },
  { property: 'workflowRules', table: 'workflow_rules', primaryKey: ['namespace_id', 'rule_id'] },
] as const;
