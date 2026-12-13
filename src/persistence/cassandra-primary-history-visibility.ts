/**
 * Workflow visibility: list and count queries over the Cassandra visibility store, and the
 * visibility projection outbox.
 *
 * Invariants: list and count are reads; projection outbox claims walk owned shards round-robin
 * (visibilityProjectionShardCursor) and complete and retry are fenced by the shard's range ID.
 */
import {
  compareWorkflowVisibilityCursor,
  sortWorkflowVisibilityDocuments,
  validateWorkflowVisibilityCursor,
  workflowVisibilitySortValues,
  workflowVisibilityDocumentFromHistory,
  workflowVisibilityMatchesFilter,
} from './cassandra-workflow-visibility.js';
import type { WorkflowVisibilityDocument } from './workflow-visibility.js';
import type {
  WorkflowVisibilityProjectionClaimResult,
  WorkflowVisibilityProjectionOutboxItem,
} from './store.js';
import type {
  WorkflowStatus,
  WorkflowFilter,
  WorkflowRecord,
  WorkflowListCursor,
  WorkflowListPage,
  WorkflowKey,
} from '../domain.js';
import { workflowHistoryShardId } from '../history/history-shards.js';
import { validateWorkflowVisibilityPage, listWorkflowVisibilityAtOffset } from './cassandra-primary-history-helpers.js';
import type { CassandraPrimaryHistoryRuntimeHost } from './cassandra-primary-history-runtime-host.js';
import { retryDelayMsWithJitter } from './retry-backoff.js';

export function workflowVisibilityStatusCounts(
  documents: WorkflowVisibilityDocument[],
): Array<{ status: WorkflowStatus; count: number }> {
  const counts = new Map<WorkflowStatus, number>();
  for (const document of documents) counts.set(document.status, (counts.get(document.status) ?? 0) + 1);
  return [...counts].map(([status, count]) => ({ status, count }))
    .sort((left, right) => left.status < right.status ? -1 : left.status > right.status ? 1 : 0);
}

/** Members of the owning store that this component reads; see CassandraPrimaryHistoryRuntimeHost. */
export type CassandraPrimaryVisibilityHost = Pick<CassandraPrimaryHistoryRuntimeHost,
  'namespaces' | 'workflowVisibility' | 'searchAttributeValueSizeLimitProvider'
  | 'autoResetPointsLimitProvider' | 'shardCoordinator' | 'historyShardCount' | 'getWorkflow' | 'listHistory'
  | 'listNamespaces' | 'listCustomSearchAttributes' | 'requiredOwnedShardRangeId'
>;

export class CassandraPrimaryVisibility {
  private visibilityProjectionShardCursor = 0;

  constructor(private readonly host: CassandraPrimaryVisibilityHost) {}

  async listWorkflows(
    namespaceId: string,
    filter: WorkflowFilter,
    pageSize: number,
    offset: number,
  ): Promise<WorkflowRecord[]> {
    validateWorkflowVisibilityPage(pageSize, offset);
    if (filter.workflowId !== undefined && filter.runId !== undefined) {
      const document = await this.getWorkflowVisibilitySnapshot({
        namespaceId,
        workflowId: filter.workflowId,
        runId: filter.runId,
      });
      return sortWorkflowVisibilityDocuments(
        document && workflowVisibilityMatchesFilter(document, namespaceId, filter) ? [document] : [],
        filter,
        false,
      ).slice(offset, offset + pageSize);
    }
    return listWorkflowVisibilityAtOffset(pageSize, offset, (size, cursor) =>
      this.host.workflowVisibility.listVisibilityDocumentsPage([namespaceId], filter, size, cursor, false));
  }

  async listWorkflowsAcrossNamespaces(
    filter: WorkflowFilter,
    pageSize: number,
    offset: number,
  ): Promise<WorkflowRecord[]> {
    validateWorkflowVisibilityPage(pageSize, offset);
    const namespaces = await this.host.listNamespaces();
    return listWorkflowVisibilityAtOffset(pageSize, offset, (size, cursor) =>
      this.host.workflowVisibility.listVisibilityDocumentsPage(
        namespaces.map(namespace => namespace.id), filter, size, cursor, true,
      ));
  }

  async listWorkflowsPage(
    namespaceId: string,
    filter: WorkflowFilter,
    pageSize: number,
    cursor?: WorkflowListCursor,
  ): Promise<WorkflowListPage<WorkflowRecord>> {
    if (cursor) validateWorkflowVisibilityCursor(cursor, filter, false);
    if (!Number.isSafeInteger(pageSize) || pageSize < 1 || pageSize > 1_001) {
      throw new RangeError('Workflow visibility page size must be between 1 and 1001');
    }
    if (filter.workflowId !== undefined && filter.runId !== undefined) {
      const document = await this.getWorkflowVisibilitySnapshot({
        namespaceId,
        workflowId: filter.workflowId,
        runId: filter.runId,
      });
      const ordered = document && workflowVisibilityMatchesFilter(document, namespaceId, filter)
        ? sortWorkflowVisibilityDocuments([document], filter, false)
        : [];
      const page = cursor
        ? ordered.filter(item => compareWorkflowVisibilityCursor(item, cursor, filter, false) > 0)
        : ordered;
      return {
        records: page.slice(0, pageSize),
        cursors: page.slice(0, pageSize).map(item => ({ sortValues: workflowVisibilitySortValues(item, filter, false) })),
      };
    }
    return this.host.workflowVisibility.listVisibilityDocumentsPage([namespaceId], filter, pageSize, cursor, false);
  }

  async listWorkflowsAcrossNamespacesPage(
    filter: WorkflowFilter,
    pageSize: number,
    cursor?: WorkflowListCursor,
  ): Promise<WorkflowListPage<WorkflowRecord>> {
    if (cursor) validateWorkflowVisibilityCursor(cursor, filter, true);
    if (!Number.isSafeInteger(pageSize) || pageSize < 1 || pageSize > 1_001) {
      throw new RangeError('Workflow visibility page size must be between 1 and 1001');
    }
    const namespaces = await this.host.listNamespaces();
    return this.host.workflowVisibility.listVisibilityDocumentsPage(
      namespaces.map(namespace => namespace.id),
      filter,
      pageSize,
      cursor,
      true,
    );
  }

  async countWorkflows(namespaceId: string, filter: WorkflowFilter): Promise<number> {
    if (filter.workflowId !== undefined && filter.runId !== undefined) {
      const document = await this.getWorkflowVisibilitySnapshot({
        namespaceId,
        workflowId: filter.workflowId,
        runId: filter.runId,
      });
      return document && workflowVisibilityMatchesFilter(document, namespaceId, filter) ? 1 : 0;
    }
    return this.host.workflowVisibility.countVisibilityDocuments([namespaceId], filter);
  }

  async countWorkflowsAcrossNamespaces(filter: WorkflowFilter): Promise<number> {
    const namespaces = await this.host.listNamespaces();
    return this.host.workflowVisibility.countVisibilityDocuments(namespaces.map(namespace => namespace.id), filter);
  }

  async countWorkflowsByStatus(
    namespaceId: string,
    filter: WorkflowFilter,
  ): Promise<Array<{ status: WorkflowStatus; count: number }>> {
    if (filter.workflowId !== undefined && filter.runId !== undefined) {
      const document = await this.getWorkflowVisibilitySnapshot({
        namespaceId,
        workflowId: filter.workflowId,
        runId: filter.runId,
      });
      return workflowVisibilityStatusCounts(
        document && workflowVisibilityMatchesFilter(document, namespaceId, filter) ? [document] : [],
      );
    }
    return this.host.workflowVisibility.countVisibilityDocumentsByStatus([namespaceId], filter);
  }

  async countWorkflowsBySearchAttribute(
    namespaceId: string | undefined,
    filter: WorkflowFilter,
    attributeName: string,
  ): Promise<Array<{ value: string; count: number }>> {
    const namespaceIds = namespaceId === undefined
      ? (await this.host.listNamespaces()).map(namespace => namespace.id)
      : [namespaceId];
    return this.host.workflowVisibility.countVisibilityDocumentsBySearchAttribute(namespaceIds, filter, attributeName);
  }

  async countWorkflowsAcrossNamespacesByStatus(
    filter: WorkflowFilter,
  ): Promise<Array<{ status: WorkflowStatus; count: number }>> {
    const namespaces = await this.host.listNamespaces();
    return this.host.workflowVisibility.countVisibilityDocumentsByStatus(namespaces.map(namespace => namespace.id), filter);
  }

  async processWorkflowVisibilityProjectionBatch(
    now: number,
    leaseMs: number,
    limit: number,
  ): Promise<{ processed: number; failures: number }> {
    if (!Number.isSafeInteger(now) || now < 0 || !Number.isSafeInteger(leaseMs) || leaseMs < 1 ||
      !Number.isSafeInteger(limit) || limit < 1) {
      throw new RangeError('Cassandra Workflow Visibility projection batch options are invalid');
    }
    const claim = await this.claimWorkflowVisibilityProjectionOutboxWithDiagnostics(Math.max(now, Date.now()), leaseMs, limit);
    const result = { processed: claim.items.length, failures: claim.failures };
    for (const item of claim.items) {
      try {
        const document = await this.getWorkflowVisibilitySnapshot(item);
        await this.host.workflowVisibility.projectVisibilitySnapshot(item, item.revision, document);
        await this.completeWorkflowVisibilityProjectionOutbox(item, item.revision, item.leaseUntil);
      } catch (error) {
        result.failures += 1;
        const retryDelayMs = retryDelayMsWithJitter(item.attempts + 1);
        await this.retryWorkflowVisibilityProjectionOutbox(
          item, item.revision, item.leaseUntil, Date.now() + retryDelayMs, String(error),
        );
      }
    }
    return result;
  }

  async claimWorkflowVisibilityProjectionOutboxWithDiagnostics(
    now: number,
    leaseMs: number,
    limit: number,
  ): Promise<WorkflowVisibilityProjectionClaimResult> {
    if (!Number.isSafeInteger(now) || now < 0 || !Number.isSafeInteger(leaseMs) || leaseMs < 1 ||
      !Number.isSafeInteger(limit) || limit < 1) {
      throw new RangeError('Cassandra Visibility projection claim options are invalid');
    }
    const ownedShards = await this.host.shardCoordinator.ownedShardIds();
    if (ownedShards.length === 0) return { items: [], failures: 0 };
    const start = this.visibilityProjectionShardCursor % ownedShards.length;
    this.visibilityProjectionShardCursor = (start + 1) % ownedShards.length;
    const items: WorkflowVisibilityProjectionOutboxItem[] = [];
    let failures = 0;
    for (let offset = 0; offset < ownedShards.length && items.length < limit; offset += 1) {
      const shardId = ownedShards[(start + offset) % ownedShards.length]!;
      const rangeId = await this.host.requiredOwnedShardRangeId(shardId);
      await this.host.workflowVisibility.initializeShardOutbox(shardId, rangeId);
      const shardClaim = await this.host.workflowVisibility.claimShard(
        shardId, rangeId, now, leaseMs, Math.min(100, limit - items.length),
      );
      items.push(...shardClaim.items);
      failures += shardClaim.failures;
    }
    return { items, failures };
  }

  async claimWorkflowVisibilityProjectionOutbox(
    now: number,
    leaseMs: number,
    limit: number,
  ): Promise<WorkflowVisibilityProjectionClaimResult['items']> {
    return (await this.claimWorkflowVisibilityProjectionOutboxWithDiagnostics(now, leaseMs, limit)).items;
  }

  async completeWorkflowVisibilityProjectionOutbox(
    key: WorkflowKey,
    revision: number,
    leaseUntil: number,
  ): Promise<boolean> {
    const shardId = workflowHistoryShardId(key.namespaceId, key.workflowId, this.host.historyShardCount);
    const rangeId = await this.host.requiredOwnedShardRangeId(shardId);
    return this.host.workflowVisibility.completeProjection(shardId, rangeId, key, revision, leaseUntil);
  }

  async retryWorkflowVisibilityProjectionOutbox(
    key: WorkflowKey,
    revision: number,
    leaseUntil: number,
    availableAt: number,
    error: string,
  ): Promise<boolean> {
    const shardId = workflowHistoryShardId(key.namespaceId, key.workflowId, this.host.historyShardCount);
    const rangeId = await this.host.requiredOwnedShardRangeId(shardId);
    return this.host.workflowVisibility.retryProjection(shardId, rangeId, key, revision, leaseUntil, availableAt, error);
  }

  async getWorkflowVisibilitySnapshot(key: WorkflowKey): Promise<import('./workflow-visibility.js').WorkflowVisibilityDocument | undefined> {
    const workflow = await this.host.getWorkflow(key);
    if (!workflow) return undefined;
    const [customTypes, history, namespace] = await Promise.all([
      this.host.listCustomSearchAttributes(key.namespaceId),
      this.host.listHistory(key),
      this.host.namespaces.getNamespaceById(key.namespaceId),
    ]);
    const maximumSearchAttributeValueSizeBytes = this.host.searchAttributeValueSizeLimitProvider(
      namespace?.name ?? key.namespaceId,
    );
    const maximumAutoResetPoints = this.host.autoResetPointsLimitProvider(namespace?.name ?? key.namespaceId);
    return workflowVisibilityDocumentFromHistory(
      workflow, history, customTypes, maximumSearchAttributeValueSizeBytes, maximumAutoResetPoints,
    );
  }
}
