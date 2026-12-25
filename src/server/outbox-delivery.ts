/**
 * One batch of each durable outbox: Cassandra History projection, cross-cluster replication, task queue user data
 * replication (both directions), Matching task delivery, worker versioning projection, and external visibility
 * projection. Each drain returns how many items it handled and how many failed; failed items are rescheduled with
 * jittered exponential backoff. Replication retries honor HTTP retry hints up to 60 seconds. background.ts decides when each drain runs.
 */
import { status } from '@grpc/grpc-js';
import { forEachConcurrent } from '../async-concurrency.js';
import {
  UndeliverableMatchingSnapshotError,
  type LeasedTask,
  type MatchingTaskSnapshot,
  type ReplicationOutboxRecord,
} from '../domain.js';
import type { TemporalHistoryClient } from '../history/history-client.js';
import { eventAttributes, historyEventId } from '../history/events.js';
import { mergeTaskPriority, workflowPriorityFromHistory } from '../history/workflows/workflow-service-support.js';
import type { TemporalMatchingClient } from '../matching/matching-client.js';
import {
  isValidMatchingTaskFairnessWeight,
  matchingTaskFairnessWeight,
  matchingTaskQueueType,
  type AsyncMatchingTaskStore,
} from '../matching/matching-task-store.js';
import type { CassandraHistoryStore } from '../persistence/cassandra-history.js';
import type { CassandraPrimaryHistoryRuntime } from '../persistence/cassandra-primary-history-runtime.js';
import type { ElasticsearchVisibilityStore } from '../persistence/elasticsearch-visibility-store.js';
import { MAX_DURABLE_RETRY_DELAY_MS, retryDelayMsWithJitter } from '../persistence/retry-backoff.js';
import { CASSANDRA_HISTORY_OUTBOX_LEASE_MS } from '../persistence/postgres-history-execution-store.js';
import type { NativeAsyncEventStore } from '../persistence/store.js';
import { replicationRequestTimeoutMs } from '../config/runtime-settings.js';
import { isLoopbackHost } from '../transport/network-address.js';
import { replicationSigningSecret, signReplicationRequest } from '../transport/replication-auth.js';
import { compareStringsOrdinal } from '../string-order.js';
import { temporal } from '../temporal-proto.js';
import type { WorkerControllerService } from '../worker-controller/index.js';
import type { ServerConfig } from './config.js';

export interface BackgroundBatchResult {
  processed: number;
  failures: number;
}

/** Matching task outbox items one drain delivers at the same time. */
const MATCHING_TASK_DELIVERY_CONCURRENCY = 4;
const REPLICATION_OUTBOX_DELIVERY_CONCURRENCY = 4;
const REPLICATION_OUTBOX_BATCH_SIZE = 16;
const REPLICATION_OUTBOX_LEASE_GRACE_MS = 30_000;

/** Parses a Retry-After delta or HTTP date, bounded by the outbox's maximum retry delay. */
function retryAfterDelayMs(value: string | null, now: number): number | undefined {
  if (!value) return undefined;
  const retryAfter = value.trim();
  if (/^\d+$/.test(retryAfter)) {
    return Math.min(MAX_DURABLE_RETRY_DELAY_MS, Number(retryAfter) * 1000);
  }
  const retryAt = Date.parse(retryAfter);
  return Number.isFinite(retryAt)
    ? Math.min(MAX_DURABLE_RETRY_DELAY_MS, Math.max(0, retryAt - now))
    : undefined;
}

/** Matching rejected the immutable request itself, so retrying the same outbox revision cannot succeed. */
function undeliverableMatchingRequest(error: unknown): boolean {
  return (error as { code?: unknown } | null)?.code === status.INVALID_ARGUMENT;
}

export interface OutboxDeliveryDependencies {
  config: ServerConfig;
  asyncStore: NativeAsyncEventStore | undefined;
  cassandraHistoryStore: CassandraHistoryStore | undefined;
  cassandraPrimaryStore: CassandraPrimaryHistoryRuntime | undefined;
  matchingTaskQueue: AsyncMatchingTaskStore | undefined;
  matchingClient: TemporalMatchingClient | undefined;
  historyClient: TemporalHistoryClient | undefined;
  workerControllerService: WorkerControllerService | undefined;
  externalVisibilityStore: ElasticsearchVisibilityStore | undefined;
}

export interface OutboxDrains {
  drainCassandraHistoryOutbox(): Promise<BackgroundBatchResult>;
  drainReplicationOutbox(): Promise<BackgroundBatchResult>;
  drainTaskQueueUserDataReplicationOutbox(): Promise<BackgroundBatchResult>;
  drainInboundTaskQueueUserDataReplicationOutbox(): Promise<BackgroundBatchResult>;
  drainMatchingTaskOutbox(): Promise<BackgroundBatchResult>;
  drainWorkerVersioningProjectionOutbox(): Promise<BackgroundBatchResult>;
  drainWorkflowVisibilityProjectionOutbox(): Promise<BackgroundBatchResult>;
}

/** The replication endpoint of a peer's frontend HTTP address; plain HTTP is accepted only on loopback. */
function replicationTargetUrl(addressValue: string): URL {
  let target: URL;
  try {
    target = new URL(addressValue);
  } catch {
    throw new Error('Remote cluster HTTP address must be an absolute URL');
  }
  if ((target.protocol !== 'https:' && target.protocol !== 'http:') || !target.hostname ||
    target.username || target.password) {
    throw new Error('Remote cluster HTTP address must use HTTP or HTTPS without embedded credentials');
  }
  const loopback = isLoopbackHost(target.hostname);
  if (target.protocol === 'http:' && !loopback) {
    throw new Error('Remote cluster HTTP address must use HTTPS outside loopback');
  }
  target.pathname = '/internal/replication/v1/snapshot';
  target.search = '';
  target.hash = '';
  return target;
}

export function createOutboxDrains(deps: OutboxDeliveryDependencies): OutboxDrains {
  const {
    asyncStore, cassandraHistoryStore, cassandraPrimaryStore, matchingTaskQueue, matchingClient, historyClient,
    workerControllerService, externalVisibilityStore,
  } = deps;
  const localClusterName = deps.config.cluster.name;
  const replicationAuthConfig = deps.config.replicationAuth;

  async function drainCassandraHistoryOutbox(): Promise<BackgroundBatchResult> {
    const historyStore = asyncStore;
    if (!historyStore?.processCassandraHistoryOutboxBatch || !cassandraHistoryStore ||
      !await historyStore.isHistoryClusterLeader()) {
      return { processed: 0, failures: 0 };
    }
    return historyStore.processCassandraHistoryOutboxBatch(Date.now(), CASSANDRA_HISTORY_OUTBOX_LEASE_MS, 20);
  }

  async function drainReplicationOutbox(): Promise<BackgroundBatchResult> {
    const result: BackgroundBatchResult = { processed: 0, failures: 0 };
    const historyStore = asyncStore;
    if (!historyStore || !cassandraPrimaryStore && !replicationAuthConfig) return result;
    if (!cassandraPrimaryStore && !await historyStore.isHistoryClusterLeader() ||
      cassandraPrimaryStore && !await historyStore.hasOwnedHistoryShards()) return result;
    if (cassandraPrimaryStore) {
      try {
        result.processed += await cassandraPrimaryStore.processClusterSearchAttributeReplicationBatch();
      } catch (error) {
        result.failures += 1;
        console.error('Cluster Search Attribute replication reconciliation failed', error);
      }
    }
    if (!replicationAuthConfig) return result;
    const requestTimeoutMs = replicationRequestTimeoutMs();
    const outboxLeaseMs = requestTimeoutMs + REPLICATION_OUTBOX_LEASE_GRACE_MS;
    let claimedCount = 0;
    while (claimedCount < REPLICATION_OUTBOX_BATCH_SIZE) {
      const items: ReplicationOutboxRecord[] = [];
      let claimFailed = false;
      let claimError: unknown;
      const claimCount = Math.min(REPLICATION_OUTBOX_DELIVERY_CONCURRENCY,
        REPLICATION_OUTBOX_BATCH_SIZE - claimedCount);
      for (let index = 0; index < claimCount; index += 1) {
        try {
          const claim = historyStore.claimReplicationOutboxWithDiagnostics
            ? await historyStore.claimReplicationOutboxWithDiagnostics(Date.now(), outboxLeaseMs)
            : { item: await historyStore.claimReplicationOutbox(Date.now(), outboxLeaseMs), failures: 0 };
          result.failures += claim.failures;
          if (!claim.item) break;
          items.push(claim.item);
        } catch (error) {
          claimFailed = true;
          claimError = error;
          break;
        }
      }
      if (items.length === 0) {
        if (claimFailed) {
          result.failures += 1;
          console.error('Replication outbox claim failed', claimError);
        }
        return result;
      }
      claimedCount += items.length;
      result.processed += items.length;
      const deliveries = await Promise.allSettled(items.map(async item => {
        let retryAfterMs: number | undefined;
        try {
          const remote = await historyStore.getRemoteClusterByName(item.peerClusterName);
          if (!remote || !remote.connectionEnabled || !remote.replicationEnabled) {
            throw new Error(`Remote cluster ${item.peerClusterName} is unavailable for replication`);
          }
          if (!remote.frontendHttpAddress) throw new Error(`Remote cluster ${item.peerClusterName} has no HTTP address`);
          // Each peer's own key when it has one, so a peer cannot reuse what it receives to impersonate this cluster.
          const signingSecret = replicationSigningSecret(replicationAuthConfig, item.peerClusterName);
          if (!signingSecret) {
            throw new Error(`No replication secret is configured for remote cluster ${item.peerClusterName}; ` +
              'add it to TEMPORAL_REPLICATION_CLUSTER_SECRETS');
          }
          const body = `{"senderClusterName":${JSON.stringify(localClusterName)},` +
            `"snapshotSequence":${item.snapshotSequence},"snapshot":${item.snapshotJson}}`;
          const response = await fetch(replicationTargetUrl(remote.frontendHttpAddress), {
            method: 'POST',
            headers: {
              'content-type': 'application/json',
              ...signReplicationRequest(signingSecret, localClusterName, body),
            },
            body,
            // A redirect would resend the signed snapshot to a location the operator did not configure.
            redirect: 'manual',
            signal: AbortSignal.timeout(requestTimeoutMs),
          });
          await response.body?.cancel().catch(() => undefined);
          if (response.status >= 300 && response.status < 400 || response.type === 'opaqueredirect') {
            throw new Error(`Remote cluster ${item.peerClusterName} answered with a redirect, which replication does not follow`);
          }
          if (!response.ok) {
            retryAfterMs = retryAfterDelayMs(response.headers.get('retry-after'), Date.now());
            throw new Error(`Remote cluster ${item.peerClusterName} returned HTTP ${response.status}`);
          }
          await historyStore.completeReplicationOutbox(item.id, item.revision, item.leaseUntil);
          return false;
        } catch (error) {
          const attempts = item.attempts + 1;
          const retryDelayMs = retryDelayMsWithJitter(attempts,
            retryAfterMs === undefined ? {} : { minimumDelayMs: retryAfterMs });
          await historyStore.retryReplicationOutbox(item.id, item.revision, item.leaseUntil,
            Date.now() + retryDelayMs, String(error));
          console.error(`Replication delivery to ${item.peerClusterName} failed`, error);
          return true;
        }
      }));
      for (let index = 0; index < deliveries.length; index += 1) {
        const delivery = deliveries[index]!;
        if (delivery.status === 'fulfilled') {
          if (delivery.value) result.failures += 1;
        } else {
          result.failures += 1;
          console.error(`Replication delivery to ${items[index]!.peerClusterName} failed`, delivery.reason);
        }
      }
      if (claimFailed) {
        result.failures += 1;
        console.error('Replication outbox claim failed', claimError);
        return result;
      }
    }
    return result;
  }

  async function drainTaskQueueUserDataReplicationOutbox(): Promise<BackgroundBatchResult> {
    const result: BackgroundBatchResult = { processed: 0, failures: 0 };
    if (!matchingTaskQueue || !historyClient) return result;
    const items = await matchingTaskQueue.claimTaskQueueUserDataReplicationOutbox(Date.now(), 15_000, 50);
    for (const item of items) {
      result.processed += 1;
      try {
        const outcome = await historyClient.queueTaskQueueUserDataReplication({
          namespaceId: item.namespaceId,
          taskQueue: item.taskQueue,
          sourceVersion: item.version,
          dataBase64: item.dataBase64,
        });
        if (outcome === 'deferred') {
          throw new Error('Task queue user data replication is waiting for this cluster to become active');
        }
        await matchingTaskQueue.completeTaskQueueUserDataReplicationOutbox(
          item.namespaceId, item.taskQueue, item.revision, item.leaseUntil,
        );
      } catch (error) {
        result.failures += 1;
        const attempts = item.attempts + 1;
        const retryDelayMs = retryDelayMsWithJitter(attempts);
        await matchingTaskQueue.retryTaskQueueUserDataReplicationOutbox(
          item.namespaceId, item.taskQueue, item.revision, item.leaseUntil, Date.now() + retryDelayMs, String(error),
        );
        console.error(`Task queue user data replication for ${item.namespaceId}/${item.taskQueue} failed`, error);
      }
    }
    return result;
  }

  async function drainInboundTaskQueueUserDataReplicationOutbox(): Promise<BackgroundBatchResult> {
    const result: BackgroundBatchResult = { processed: 0, failures: 0 };
    const historyStore = asyncStore;
    if (!historyStore || !matchingClient || !cassandraPrimaryStore && !await historyStore.isHistoryClusterLeader() ||
      cassandraPrimaryStore && !await historyStore.hasOwnedHistoryShards()) return result;
    const items = await historyStore.claimInboundTaskQueueUserDataReplicationOutbox(Date.now(), 15_000, 50);
    for (const item of items) {
      result.processed += 1;
      try {
        await matchingClient.applyTaskQueueUserDataReplicationEvent({
          namespaceId: item.namespaceId,
          taskQueue: item.taskQueue,
          dataBase64: item.dataBase64,
        });
        await historyStore.completeInboundTaskQueueUserDataReplicationOutbox(
          item.namespaceId, item.taskQueue, item.revision, item.leaseUntil,
        );
      } catch (error) {
        result.failures += 1;
        const attempts = item.attempts + 1;
        const retryDelayMs = retryDelayMsWithJitter(attempts);
        await historyStore.retryInboundTaskQueueUserDataReplicationOutbox(
          item.namespaceId, item.taskQueue, item.revision, item.leaseUntil,
          Date.now() + retryDelayMs, String(error),
        );
        console.error(`Inbound task queue user data replication for ${item.namespaceId}/${item.taskQueue} failed`, error);
      }
    }
    return result;
  }

  async function drainMatchingTaskOutbox(): Promise<BackgroundBatchResult> {
    const result: BackgroundBatchResult = { processed: 0, failures: 0 };
    if (!matchingClient) return result;
    const historyStore = asyncStore;
    if (!historyStore || !await historyStore.hasOwnedHistoryShards()) return result;
    // A recovery batch can contain 50 tasks from one namespace. Share the lookup only within this drain.
    const namespaces = new Map<string, ReturnType<typeof historyStore.getNamespaceById>>();
    const resetBadBinaryWorkflowTask = async (snapshot: MatchingTaskSnapshot): Promise<boolean> => {
      if (!historyClient || snapshot.kind !== 'workflow' || snapshot.state !== 'queued') return false;
      let lookup = namespaces.get(snapshot.namespaceId);
      if (!lookup) {
        lookup = historyStore.getNamespaceById(snapshot.namespaceId);
        namespaces.set(snapshot.namespaceId, lookup);
      }
      const namespace = await lookup;
      if (!namespace || Object.keys(namespace.badBinaries ?? {}).length === 0) return false;
      const candidate = {
        ...snapshot,
        taskToken: '',
        leaseOwner: '',
        leaseUntil: 0,
        attempt: snapshot.attempt ?? 1,
      } as LeasedTask;
      const evaluated = await historyClient.evaluateMatchingTaskCandidates({
        namespaceId: snapshot.pollNamespaceId || snapshot.namespaceId,
        taskQueue: snapshot.taskQueue,
        taskQueueType: matchingTaskQueueType(snapshot.kind),
        kind: snapshot.kind,
        pollRequest: {},
        candidates: [candidate],
      });
      return evaluated.decisions.get(snapshot.id)?.dropReason === 'auto_reset';
    };
    const signalWorkerController = async (snapshot: MatchingTaskSnapshot): Promise<void> => {
      if (snapshot.state !== 'queued' || !workerControllerService) return;
      await workerControllerService.signalTaskAdded(
        snapshot.pollNamespaceId || snapshot.namespaceId,
        snapshot.taskQueue,
        matchingTaskQueueType(snapshot.kind),
        snapshot.availableAt,
      );
    };
    const priorityHistory = new Map<string, Promise<Uint8Array[]>>();
    const taskPriorityHistory = (key: { namespaceId: string; workflowId: string; runId: string }): Promise<Uint8Array[]> => {
      const keyId = JSON.stringify([key.namespaceId, key.workflowId, key.runId]);
      let historyPromise = priorityHistory.get(keyId);
      if (!historyPromise) {
        historyPromise = (async () => {
          const startEvent = await historyStore.getHistoryEvent(key, 1);
          const history = startEvent ? [startEvent] : [];
          const workflow = await historyStore.getWorkflow(key);
          let beforeEventId = workflow?.nextEventId ?? 1;
          while (beforeEventId > 1) {
            const page = await historyStore.listHistoryPageReverse(key, beforeEventId, 256);
            if (page.length === 0) break;
            const priorityUpdate = page.find(data =>
              eventAttributes(data, 'workflowExecutionOptionsUpdatedEventAttributes')?.priority != null,
            );
            if (priorityUpdate) {
              history.push(priorityUpdate);
              break;
            }
            const oldestEventId = historyEventId(page[page.length - 1]!);
            if (oldestEventId <= 1 || page.length < 256) break;
            beforeEventId = oldestEventId;
          }
          return history;
        })();
        priorityHistory.set(keyId, historyPromise);
      }
      return historyPromise;
    };
    const resolveTaskPriority = async (snapshot: MatchingTaskSnapshot): Promise<MatchingTaskSnapshot> => {
      if (snapshot.state === 'completed' || snapshot.state === 'deleted') return snapshot;
      if (Number.isSafeInteger(snapshot.priorityKey) && snapshot.priorityKey >= 1 && snapshot.priorityKey <= 5 &&
        isValidMatchingTaskFairnessWeight(snapshot.fairnessWeight) &&
        Buffer.byteLength(snapshot.fairnessKey, 'utf8') <= 64) return snapshot;
      const key = {
        namespaceId: snapshot.namespaceId,
        workflowId: snapshot.workflowId,
        runId: snapshot.runId,
      };
      const history = await taskPriorityHistory(key);
      let activityPriority;
      if (snapshot.kind === 'activity') {
        const scheduledEvent = await historyStore.getHistoryEvent(key, snapshot.scheduledEventId);
        const scheduledPriority = scheduledEvent
          ? eventAttributes(scheduledEvent, 'activityTaskScheduledEventAttributes')?.priority
          : undefined;
        const scheduledOptionsData = await historyStore.getScheduledActivityOptions(key, snapshot.scheduledEventId);
        const optionsData = scheduledOptionsData ?? await historyStore.getActivityExecutionOptions(key);
        const optionPriority = optionsData
          ? temporal.api.activity.v1.ActivityOptions.decode(optionsData).priority
          : undefined;
        activityPriority = mergeTaskPriority(scheduledPriority, optionPriority);
      }
      const priority = mergeTaskPriority(workflowPriorityFromHistory(history), activityPriority);
      return {
        ...snapshot,
        priorityKey: Math.max(1, Math.min(5, Math.trunc(Number(priority?.priorityKey ?? 0) || 3))),
        fairnessKey: String(priority?.fairnessKey ?? ''),
        fairnessWeight: matchingTaskFairnessWeight(Number(priority?.fairnessWeight ?? 0) || 1),
      };
    };
    if (cassandraPrimaryStore) {
      return cassandraPrimaryStore.processTransferTasks(
        Date.now(), async snapshot => {
          const prioritizedSnapshot = await resolveTaskPriority(snapshot);
          if (await resetBadBinaryWorkflowTask(prioritizedSnapshot)) return;
          try {
            await matchingClient!.syncTaskQueueTask(prioritizedSnapshot);
          } catch (error) {
            throw undeliverableMatchingRequest(error) ? new UndeliverableMatchingSnapshotError(error) : error;
          }
          await signalWorkerController(prioritizedSnapshot);
        }, 50,
      );
    }
    const { completeMatchingTaskOutbox, retryMatchingTaskOutbox } = historyStore;
    if (!historyStore.claimMatchingTaskOutbox || !completeMatchingTaskOutbox || !retryMatchingTaskOutbox) return result;
    const delivery = matchingClient;
    const items = await historyStore.claimMatchingTaskOutbox(Date.now(), 15_000, 50);
    const taskId = (value: string | undefined): bigint | undefined => {
      if (!value || !/^[1-9][0-9]*$/.test(value)) return undefined;
      try { return BigInt(value); } catch { return undefined; }
    };
    items.sort((left, right) => {
      const createdAt = left.snapshot.createdAt - right.snapshot.createdAt;
      if (createdAt) return createdAt;
      const leftTaskId = taskId(left.snapshot.temporalTaskId);
      const rightTaskId = taskId(right.snapshot.temporalTaskId);
      if (leftTaskId !== undefined && rightTaskId !== undefined && leftTaskId !== rightTaskId) {
        return leftTaskId < rightTaskId ? -1 : 1;
      }
      return compareStringsOrdinal(left.snapshot.id, right.snapshot.id);
    });
    const deliver = async (item: (typeof items)[number]): Promise<void> => {
      result.processed += 1;
      const { snapshot: sourceSnapshot } = item;
      try {
        const snapshot = await resolveTaskPriority(sourceSnapshot);
        if (await resetBadBinaryWorkflowTask(snapshot)) {
          await completeMatchingTaskOutbox.call(historyStore, sourceSnapshot.id, sourceSnapshot.revision, item.leaseUntil);
          return;
        }
        await delivery.syncTaskQueueTask(snapshot);
        await signalWorkerController(snapshot);
        await completeMatchingTaskOutbox.call(historyStore, sourceSnapshot.id, sourceSnapshot.revision, item.leaseUntil);
      } catch (error) {
        result.failures += 1;
        if (undeliverableMatchingRequest(error)) {
          // Retire the revision, keeping the error on the row, instead of retrying (and logging) it forever. A later
          // change to the task writes a new revision, which is delivered as usual.
          await completeMatchingTaskOutbox.call(
            historyStore, sourceSnapshot.id, sourceSnapshot.revision, item.leaseUntil, String(error),
          );
          console.error(`Matching rejected task ${sourceSnapshot.id} revision ${sourceSnapshot.revision}; it will not be retried`, error);
          return;
        }
        const retryDelayMs = retryDelayMsWithJitter(item.attempts + 1);
        await retryMatchingTaskOutbox.call(
          historyStore, sourceSnapshot.id, sourceSnapshot.revision, item.leaseUntil,
          Date.now() + retryDelayMs, String(error),
        );
        console.error(`Matching task delivery for ${sourceSnapshot.id} failed`, error);
      }
    };
    // The outbox holds one row per task (its latest revision), so the items are distinct tasks and none depends on
    // another's delivery. Delivering one at a time took about 12 ms an item under load (a Matching RPC and two store
    // writes) and capped History at about 200 task changes a second, so up to MATCHING_TASK_DELIVERY_CONCURRENCY
    // are in flight, started in the order sorted above. As with Temporal's transfer queue, which also delivers tasks
    // concurrently, a poller may receive a task created a few milliseconds after another one first.
    await forEachConcurrent(items, MATCHING_TASK_DELIVERY_CONCURRENCY, deliver);
    return result;
  }

  async function drainWorkerVersioningProjectionOutbox(): Promise<BackgroundBatchResult> {
    const result: BackgroundBatchResult = { processed: 0, failures: 0 };
    if (!matchingClient) return result;
    const historyStore = asyncStore;
    if (!historyStore || !await historyStore.hasOwnedHistoryShards()) return result;
    const items = await historyStore.claimWorkerVersioningProjectionOutbox(Date.now(), 15_000, 50);
    for (const item of items) {
      result.processed += 1;
      try {
        await matchingClient.syncTaskQueueVersioningProjection({
          namespaceId: item.namespaceId,
          taskQueue: item.taskQueue,
          sourceRevision: item.revision,
          payloadJson: item.payloadJson,
        });
        await historyStore.completeWorkerVersioningProjectionOutbox(
          item.namespaceId, item.taskQueue, item.revision, item.leaseUntil,
        );
      } catch (error) {
        result.failures += 1;
        if (undeliverableMatchingRequest(error)) {
          await historyStore.completeWorkerVersioningProjectionOutbox(
            item.namespaceId, item.taskQueue, item.revision, item.leaseUntil, String(error),
          );
          console.error(`Matching rejected worker versioning projection for ${item.namespaceId}/${item.taskQueue} ` +
            `revision ${item.revision}; it will not be retried`, error);
          continue;
        }
        const retryDelayMs = retryDelayMsWithJitter(item.attempts + 1);
        await historyStore.retryWorkerVersioningProjectionOutbox(
          item.namespaceId, item.taskQueue, item.revision, item.leaseUntil,
          Date.now() + retryDelayMs, String(error),
        );
        console.error(`Matching versioning projection for ${item.namespaceId}/${item.taskQueue} failed`, error);
      }
    }
    return result;
  }

  async function drainWorkflowVisibilityProjectionOutbox(): Promise<BackgroundBatchResult> {
    const result: BackgroundBatchResult = { processed: 0, failures: 0 };
    const historyStore = asyncStore;
    const visibilityStore = externalVisibilityStore;
    if (!historyStore || !visibilityStore) return result;
    const claim = historyStore.claimWorkflowVisibilityProjectionOutboxWithDiagnostics
      ? await historyStore.claimWorkflowVisibilityProjectionOutboxWithDiagnostics(Date.now(), 60_000, 100)
      : { items: await historyStore.claimWorkflowVisibilityProjectionOutbox(Date.now(), 60_000, 100), failures: 0 };
    const items = claim.items;
    result.processed = items.length;
    result.failures = claim.failures;
    const projections: Array<{
      item: typeof items[number];
      document: Awaited<ReturnType<typeof historyStore.getWorkflowVisibilitySnapshot>>;
    }> = [];
    for (const item of items) {
      try {
        projections.push({ item, document: await historyStore.getWorkflowVisibilitySnapshot(item) });
      } catch (error) {
        result.failures += 1;
        const retryDelayMs = retryDelayMsWithJitter(item.attempts + 1);
        await historyStore.retryWorkflowVisibilityProjectionOutbox(
          item, item.revision, item.leaseUntil, Date.now() + retryDelayMs, String(error),
        );
        console.error(`Visibility snapshot for ${item.namespaceId}/${item.workflowId}/${item.runId} failed`, error);
      }
    }
    if (projections.length === 0) return result;
    let projectionFailures: Awaited<ReturnType<typeof visibilityStore.applyProjections>>;
    try {
      projectionFailures = await visibilityStore.applyProjections(projections);
    } catch (error) {
      for (const { item } of projections) {
        result.failures += 1;
        const retryDelayMs = retryDelayMsWithJitter(item.attempts + 1);
        await historyStore.retryWorkflowVisibilityProjectionOutbox(
          item, item.revision, item.leaseUntil, Date.now() + retryDelayMs, String(error),
        );
      }
      console.error('Visibility projection batch failed', error);
      return result;
    }
    const failuresByItem = new Map(projectionFailures.map(failure => [failure.item, failure.error]));
    for (const { item } of projections) {
      const projectionError = failuresByItem.get(item);
      if (projectionError !== undefined) {
        result.failures += 1;
        const retryDelayMs = retryDelayMsWithJitter(item.attempts + 1);
        try {
          await historyStore.retryWorkflowVisibilityProjectionOutbox(
            item, item.revision, item.leaseUntil, Date.now() + retryDelayMs, projectionError,
          );
        } catch (error) {
          console.error(`Visibility outbox retry for ${item.namespaceId}/${item.workflowId}/${item.runId} failed`, error);
        }
        console.error(`Visibility projection for ${item.namespaceId}/${item.workflowId}/${item.runId} failed: ${projectionError}`);
        continue;
      }
      try {
        await historyStore.completeWorkflowVisibilityProjectionOutbox(item, item.revision, item.leaseUntil);
      } catch (error) {
        result.failures += 1;
        console.error(`Visibility outbox completion for ${item.namespaceId}/${item.workflowId}/${item.runId} failed`, error);
      }
    }
    return result;
  }

  return {
    drainCassandraHistoryOutbox,
    drainReplicationOutbox,
    drainTaskQueueUserDataReplicationOutbox,
    drainInboundTaskQueueUserDataReplicationOutbox,
    drainMatchingTaskOutbox,
    drainWorkerVersioningProjectionOutbox,
    drainWorkflowVisibilityProjectionOutbox,
  };
}
