/**
 * Workflow queries: QueryWorkflow and RespondQueryTaskCompleted, including query results carried by a workflow task
 * completion.
 *
 * State: owns none. Everything it reads or mutates lives on TemporalWorkflowService and is reached through the host
 * (see WorkflowServiceHost); calls to other components also go through the host, i.e. through the service's
 * delegating methods.
 * Mutates the service's queryWaiters map.
 *
 * Ordering: a query waits in queryWaiters (in this process) until a worker answers it, its timeout (at least twice
 * the poll timeout) expires, or retention deletes the run.
 */
import type { temporal as Temporal } from '@temporalio/proto';
import { randomUUID } from 'node:crypto';
import { status } from '@grpc/grpc-js';
import { temporal } from '../../temporal-proto.js';
import type { LeasedTask } from '../../domain.js';
import type { WorkflowQueryCompletion } from '../../persistence/store.js';
import { type ApiRequest, RpcError } from '../../transport/grpc.js';
import { required, taskTokenString } from '../workflow-service-helpers.js';
import { workflowStatus } from './workflow-service-support.js';
import type { WorkflowServiceHost } from './workflow-service-host.js';
import { monotonicNow } from '../../timers.js';
import { scheduleTimeout } from '../../timers.js';

/** Members of TemporalWorkflowService that WorkflowQueries uses; see WorkflowServiceHost. */
export type WorkflowQueriesHost = Pick<WorkflowServiceHost,
  | 'assertRequestTaskNamespace' | 'asyncStore' | 'key' | 'pollTimeoutMs' | 'queryWaiters'
  | 'resolveExecutionAsync' | 'workflowQueryTaskPolicySummary'
>;

export class WorkflowQueries {
  constructor(private readonly host: WorkflowQueriesHost) {}

  async queryWorkflow(
    request: ApiRequest<Temporal.api.workflowservice.v1.IQueryWorkflowRequest>,
    signal?: AbortSignal,
  ): Promise<unknown> {
    const { record } = await this.host.resolveExecutionAsync(request);
    if (signal?.aborted) throw new RpcError(status.CANCELLED, 'Request was cancelled');
    const query = request.query;
    if (!query) throw new RpcError(status.INVALID_ARGUMENT, 'query is required');
    required(query.queryType, 'query.queryType');
    const rejectCondition = Number(request.queryRejectCondition ?? 0);
    if (record.status === 'paused' || record.status === 'terminated') {
      return { queryRejected: { status: workflowStatus(record.status) } };
    }
    if (record.status !== 'running') {
      if (rejectCondition === 2 || (rejectCondition === 3 && record.status !== 'completed')) {
        return { queryRejected: { status: workflowStatus(record.status) } };
      }
    }
    const queryId = randomUUID();
    const key = this.host.key(record);
    const queryData = temporal.api.query.v1.WorkflowQuery.encode(query).finish();
    const timeoutMs = Math.max(120_000, this.host.pollTimeoutMs * 2);
    const expiresAt = Date.now() + timeoutMs;
    let finishEnqueue!: () => void;
    let timedOut = false;
    const enqueueSettled = new Promise<void>(resolve => { finishEnqueue = resolve; });
    return new Promise((resolve, reject) => {
      let settled = false;
      let enqueueStarted = false;
      let cancelling = false;
      let pollTimer: ReturnType<typeof setTimeout> | undefined;
      let removeCancellationListener = (): void => undefined;
      let pollDelayMs = 250;
      let lastPollFailureLogAt: number | undefined;
      const clearPollTimer = (): void => {
        if (pollTimer) clearTimeout(pollTimer);
        pollTimer = undefined;
      };
      const resolveWaiter = (value: unknown): void => {
        if (settled) return;
        settled = true;
        timeout.clear();
        clearPollTimer();
        removeCancellationListener();
        this.host.queryWaiters.delete(queryId);
        resolve(value);
      };
      const rejectWaiter = (error: unknown): void => {
        if (settled) return;
        settled = true;
        timeout.clear();
        clearPollTimer();
        removeCancellationListener();
        this.host.queryWaiters.delete(queryId);
        reject(error);
      };
      const scheduleDurableCheck = (): void => {
        if (settled || timedOut || cancelling || pollTimer) return;
        pollTimer = setTimeout(() => {
          pollTimer = undefined;
          void (async () => {
            try {
              const stored = await this.host.asyncStore.getWorkflowQuery(queryId);
              if (stored?.state === 'completed' && stored.resultData) {
                await this.resolveWorkflowQueryCompletions([{ queryId, resultData: stored.resultData }]);
              }
            } catch (error) {
              const now = monotonicNow();
              if (lastPollFailureLogAt === undefined || now - lastPollFailureLogAt >= 30_000) {
                lastPollFailureLogAt = now;
                console.error('Failed to recheck a pending Workflow Query result', error);
              }
            }
            if (!settled && !timedOut && !cancelling) {
              pollDelayMs = Math.min(5_000, pollDelayMs * 2);
              scheduleDurableCheck();
            }
          })();
        }, pollDelayMs);
        pollTimer.unref();
      };
      const timeout = scheduleTimeout(() => {
        if (settled || cancelling) return;
        timedOut = true;
        if (!enqueueStarted) finishEnqueue();
        void enqueueSettled.then(() => this.host.asyncStore.expireWorkflowQuery(queryId)).catch(error => {
          console.error('Failed to expire timed-out Workflow Query', error);
        });
        rejectWaiter(new RpcError(status.DEADLINE_EXCEEDED, 'Workflow query timed out while waiting for a worker'));
      }, timeoutMs);
      this.host.queryWaiters.set(queryId, { resolve: resolveWaiter, reject: rejectWaiter, timeout });
      const cancelQuery = (): void => {
        if (settled || cancelling) return;
        cancelling = true;
        timeout.clear();
        clearPollTimer();
        this.host.queryWaiters.delete(queryId);
        if (!enqueueStarted) finishEnqueue();
        void enqueueSettled.then(() => this.host.asyncStore.expireWorkflowQuery(queryId))
          .catch(error => console.error('Failed to expire cancelled Workflow Query', error))
          .finally(() => rejectWaiter(new RpcError(status.CANCELLED, 'Request was cancelled')));
      };
      if (signal) {
        signal.addEventListener('abort', cancelQuery, { once: true });
        removeCancellationListener = () => signal.removeEventListener('abort', cancelQuery);
        if (signal.aborted) cancelQuery();
      }
      if (settled) return;
      const queryTaskPolicySummary = record.status === 'running'
        ? this.host.workflowQueryTaskPolicySummary(key)
        : Promise.resolve(undefined);
      void queryTaskPolicySummary.then(summary => {
        if (timedOut || settled || cancelling) return undefined;
        enqueueStarted = true;
        return this.host.asyncStore.enqueueWorkflowQuery(
          key, record.taskQueue, queryId, queryData, expiresAt, 'when-needed', summary,
        );
      }).then(
        result => {
          finishEnqueue();
          if (timedOut || settled || cancelling) return;
          if (result === undefined) return;
          if (result === 'workflow-terminated') {
            resolveWaiter({ queryRejected: { status: workflowStatus('terminated') } });
            return;
          }
          scheduleDurableCheck();
        },
        async error => {
          finishEnqueue();
          if (timedOut || settled || cancelling) return;
          try {
            await this.host.asyncStore.expireWorkflowQuery(queryId);
          } catch (expireError) {
            console.error('Failed to expire Workflow Query after enqueue failure', expireError);
          }
          rejectWaiter(error);
        },
      );
    });
  }

  async respondQueryTaskCompleted(request: ApiRequest<Temporal.api.workflowservice.v1.IRespondQueryTaskCompletedRequest>): Promise<unknown> {
    const token = taskTokenString(request.taskToken ?? new Uint8Array());
    const task = await this.host.asyncStore.getTaskByToken(token);
    if (!task || task.kind !== 'workflow-query' || !task.queryId) {
      throw new RpcError(status.NOT_FOUND, 'Query task token is unknown or expired');
    }
    await this.host.assertRequestTaskNamespace(request, task);
    const completion: WorkflowQueryCompletion = {
      queryId: task.queryId,
      resultData: temporal.api.query.v1.WorkflowQueryResult.encode({
        resultType: Number(request.completedType ?? temporal.api.enums.v1.QueryResultType.QUERY_RESULT_TYPE_UNSPECIFIED),
        answer: request.queryResult ?? null,
        errorMessage: request.errorMessage ?? '',
        failure: request.failure ?? null,
      }).finish(),
    };
    await this.completeQueryTask(token, task, completion);
    return {};
  }

  async completeQueryTask(token: string, task: LeasedTask, completion: WorkflowQueryCompletion): Promise<void> {
    const saved = await this.host.asyncStore.completeTaskAndAppendHistory(token, task, [], {
      newTasks: [],
      queryCompletions: [completion],
    });
    if (!saved) throw new RpcError(status.NOT_FOUND, 'Query task token was completed by another worker');
    await this.resolveWorkflowQueryCompletions([completion]);
  }

  async resolveWorkflowQueryCompletions(completions: WorkflowQueryCompletion[]): Promise<void> {
    for (const completion of completions) {
      const waiter = this.host.queryWaiters.get(completion.queryId);
      if (!waiter) continue;
      const stored = await this.host.asyncStore.getWorkflowQuery(completion.queryId);
      if (!stored || stored.state !== 'completed' || !stored.resultData) continue;
      waiter.timeout.clear();
      this.host.queryWaiters.delete(completion.queryId);
      const result = temporal.api.query.v1.WorkflowQueryResult.decode(stored.resultData);
      if (result.resultType === temporal.api.enums.v1.QueryResultType.QUERY_RESULT_TYPE_ANSWERED) {
        waiter.resolve({ queryResult: result.answer ?? { payloads: [] } });
      } else {
        // As in Temporal, a failed query answer is serviceerror.QueryFailed: INVALID_ARGUMENT with
        // QueryFailedFailure details.
        const detail = temporal.api.errordetails.v1.QueryFailedFailure.encode({
          ...(result.failure ? { failure: result.failure } : {}),
        }).finish();
        waiter.reject(new RpcError(status.INVALID_ARGUMENT,
          result.errorMessage || result.failure?.message || 'Workflow query failed', [{
            typeUrl: 'type.googleapis.com/temporal.api.errordetails.v1.QueryFailedFailure',
            value: detail,
          }]));
      }
    }
  }
}
