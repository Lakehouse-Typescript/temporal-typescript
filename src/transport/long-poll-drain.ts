import { status, type ServerUnaryCall, type sendUnaryData, type UntypedServiceImplementation } from '@grpc/grpc-js';
import { temporal } from '../temporal-proto.js';
import { asServiceError, RpcError } from './grpc.js';

/**
 * How a long-running call ends when the server drains: `empty` answers with an empty response, which Temporal
 * SDKs treat like a poll timeout; `unavailable` fails the call with UNAVAILABLE so clients retry elsewhere.
 */
export type DrainResponse = 'empty' | 'unavailable';

export type LongPollClassifier = (methodName: string, request: Record<string, unknown>) => DrainResponse | undefined;

type UnaryHandler = (call: ServerUnaryCall<Record<string, unknown>, unknown>, callback: sendUnaryData<unknown>) => void;

const taskQueuePollMethods = new Set(['pollWorkflowTaskQueue', 'pollActivityTaskQueue', 'pollNexusTaskQueue']);
const otherFrontendLongPollMethods = new Set([
  'pollWorkflowExecutionUpdate',
  'pollWorkflowExecutionTimeSkipping',
  'pollActivityExecution',
  'pollNexusOperationExecution',
]);

function hasLongPollToken(request: Record<string, unknown>): boolean {
  const token = request.longPollToken;
  return typeof token === 'string' ? token.length > 0 : token instanceof Uint8Array && token.length > 0;
}

function updateWorkflowExecutionWaits(request: Record<string, unknown>): boolean {
  const updateRequest = request.request as { meta?: { updateId?: unknown } } | null | undefined;
  if (typeof updateRequest?.meta?.updateId !== 'string' || updateRequest.meta.updateId.length === 0) return false;
  const waitPolicy = request.waitPolicy as { lifecycleStage?: unknown } | null | undefined;
  const stage = Number(waitPolicy?.lifecycleStage ??
    temporal.api.enums.v1.UpdateWorkflowExecutionLifecycleStage.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_UNSPECIFIED);
  const lifecycleStages = temporal.api.enums.v1.UpdateWorkflowExecutionLifecycleStage;
  return stage === lifecycleStages.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_UNSPECIFIED ||
    stage === lifecycleStages.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ACCEPTED ||
    stage === lifecycleStages.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_COMPLETED;
}

/** Long polls served by the WorkflowService on the frontend and the internal History API. */
export const workflowServiceLongPolls: LongPollClassifier = (methodName, request) => {
  if (taskQueuePollMethods.has(methodName)) return 'empty';
  if (otherFrontendLongPollMethods.has(methodName)) return 'unavailable';
  if (methodName === 'queryWorkflow') return 'unavailable';
  if (methodName === 'updateWorkflowExecution' && updateWorkflowExecutionWaits(request)) return 'unavailable';
  if (methodName === 'executeMultiOperation' && Array.isArray(request.operations)) {
    const update = request.operations[1]?.updateWorkflow as Record<string, unknown> | undefined;
    if (update && updateWorkflowExecutionWaits(update)) return 'unavailable';
  }
  if (methodName === 'getWorkflowExecutionHistory' && request.waitNewEvent === true) return 'unavailable';
  if ((methodName === 'describeActivityExecution' || methodName === 'describeNexusOperationExecution') &&
    hasLongPollToken(request)) return 'unavailable';
  return undefined;
};

/** Long polls served by the MatchingService. */
export const matchingServiceLongPolls: LongPollClassifier = methodName => {
  if (taskQueuePollMethods.has(methodName)) return 'empty';
  if (methodName === 'getTaskQueueUserData') return 'empty';
  if (methodName === 'dispatchNexusTask' || methodName === 'dispatchWorkerCommand') return 'unavailable';
  return undefined;
};

function shuttingDownError(): RpcError {
  return new RpcError(status.UNAVAILABLE, 'Server is shutting down');
}

/** Marks a call cancelled so the wrapped operation stops waiting and releases its poller registration. */
function cancelUnderlyingCall(call: ServerUnaryCall<Record<string, unknown>, unknown>): void {
  try {
    (call as { cancelled: boolean }).cancelled = true;
  } catch {
    // Some synthetic calls expose a read-only cancelled flag; the emitted event still reaches listeners.
  }
  const emitter = call as unknown as { emit?: (event: string, ...args: unknown[]) => boolean };
  if (typeof emitter.emit === 'function') {
    try {
      emitter.emit('cancelled', 'cancelled');
    } catch (error) {
      console.error('Long poll cancellation listener failed', error);
    }
  }
}

/**
 * Tracks in-flight long polls so shutdown can answer them immediately instead of waiting up to the 50-second
 * poll timeout. After `drain()` starts, new long polls fail fast with UNAVAILABLE so workers retry elsewhere.
 */
export class LongPollDrainer {
  private draining = false;
  private readonly inFlight = new Set<() => void>();
  private readonly handlerCompletions = new Set<Promise<void>>();

  get inFlightCount(): number {
    return this.inFlight.size;
  }

  get isDraining(): boolean {
    return this.draining;
  }

  waitForHandlers(): Promise<void> {
    return Promise.all([...this.handlerCompletions]).then(() => undefined);
  }

  wrapHandlers(handlers: UntypedServiceImplementation, classify: LongPollClassifier): UntypedServiceImplementation {
    const wrapped: UntypedServiceImplementation = {};
    for (const [methodName, implementation] of Object.entries(handlers)) {
      const invoke = implementation as unknown as UnaryHandler;
      wrapped[methodName] = ((call: ServerUnaryCall<Record<string, unknown>, unknown>, callback: sendUnaryData<unknown>) => {
        const drainResponse = classify(methodName, (call.request ?? {}) as Record<string, unknown>);
        if (drainResponse === undefined) {
          invoke(call, callback);
          return;
        }
        if (this.draining) {
          callback(asServiceError(shuttingDownError(), call.getPath()));
          return;
        }
        let settled = false;
        const settle = (): boolean => {
          if (settled) return false;
          settled = true;
          this.inFlight.delete(cancel);
          return true;
        };
        let finishHandler!: () => void;
        const handlerCompletion = new Promise<void>(resolve => { finishHandler = resolve; });
        const finish: sendUnaryData<unknown> = (error, response) => {
          this.handlerCompletions.delete(handlerCompletion);
          finishHandler();
          if (settle()) callback(error, response);
        };
        const cancel = (): void => {
          if (!settle()) return;
          if (drainResponse === 'empty') callback(null, {});
          else callback(asServiceError(shuttingDownError(), call.getPath()));
          cancelUnderlyingCall(call);
        };
        this.handlerCompletions.add(handlerCompletion);
        this.inFlight.add(cancel);
        try {
          invoke(call, finish);
        } catch (error) {
          finish(asServiceError(error, call.getPath()));
        }
      }) as unknown as UntypedServiceImplementation[string];
    }
    return wrapped;
  }

  /** Stops admitting long polls and answers every in-flight one; returns how many were answered. */
  drain(): number {
    this.draining = true;
    const pending = [...this.inFlight];
    for (const cancel of pending) cancel();
    return pending.length;
  }
}
