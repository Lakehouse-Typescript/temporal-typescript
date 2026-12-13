import { randomUUID } from 'node:crypto';
import { status, type UntypedServiceImplementation } from '@grpc/grpc-js';
import type { google, temporal as Temporal } from '@temporalio/proto';
import type { NativeAsyncEventStore } from '../persistence/store.js';
import { waitForTimeout } from '../timers.js';
import { type ApiRequest, RpcError, type RpcOperation, unary, withRpcCancellationSignal } from '../transport/grpc.js';
import { timestamp } from './events.js';
import { validateNonNegativeProtobufDuration, validateProtobufTimestamp } from './workflow-service-helpers.js';

function timestampMilliseconds(value: google.protobuf.ITimestamp | null | undefined): number {
  const timestampValue = validateProtobufTimestamp(value, 'timestamp');
  if (!timestampValue) throw new RpcError(status.INVALID_ARGUMENT, 'timestamp is required');
  return timestampValue.seconds * 1000 + Math.ceil(timestampValue.nanos / 1_000_000);
}

function sleepDurationMilliseconds(value: google.protobuf.IDuration | null | undefined): number {
  if (value == null) return 0;
  const duration = validateNonNegativeProtobufDuration(value, 'duration');
  if (!duration) return 0;
  return duration.seconds * 1000 + Math.ceil(duration.nanos / 1_000_000);
}

export class TemporalTestService {
  constructor(private readonly store: NativeAsyncEventStore) {}

  handlers(): UntypedServiceImplementation {
    const operations: Record<string, RpcOperation> = {
      lockTimeSkipping: () => this.lockTimeSkipping(),
      unlockTimeSkipping: () => this.unlockTimeSkipping(),
      sleep: (request, cancelled, context) =>
        withRpcCancellationSignal(cancelled, context?.onCancelled, signal => this.sleep(request, cancelled, signal)),
      sleepUntil: (request, cancelled, context) =>
        withRpcCancellationSignal(cancelled, context?.onCancelled, signal => this.sleepUntil(request, cancelled, signal)),
      unlockTimeSkippingWithSleep: (request, cancelled, context) =>
        withRpcCancellationSignal(cancelled, context?.onCancelled, signal =>
          this.unlockTimeSkippingWithSleep(request, cancelled, signal)),
      getCurrentTime: () => this.getCurrentTime(),
    };
    return Object.fromEntries(Object.entries(operations).map(([name, operation]) => [name, unary(operation)])) as UntypedServiceImplementation;
  }

  private async lockTimeSkipping(): Promise<Record<string, never>> {
    const state = await this.store.lockTestServiceTimeSkipping(Date.now());
    if (!state) throw new RpcError(status.UNAVAILABLE, 'TestService clock has not been initialized');
    return {};
  }

  private async unlockTimeSkipping(): Promise<Record<string, never>> {
    const state = await this.store.unlockTestServiceTimeSkipping(Date.now());
    if (!state) throw new RpcError(status.FAILED_PRECONDITION, 'Time skipping is already unlocked');
    return {};
  }

  private async sleep(
    request: ApiRequest<Temporal.api.testservice.v1.ISleepRequest>,
    cancelled: () => boolean,
    signal: AbortSignal,
  ): Promise<Record<string, never>> {
    await this.sleepFor(sleepDurationMilliseconds(request.duration), cancelled, false, signal);
    return {};
  }

  private async sleepUntil(
    request: ApiRequest<Temporal.api.testservice.v1.ISleepUntilRequest>,
    cancelled: () => boolean,
    signal: AbortSignal,
  ): Promise<Record<string, never>> {
    const targetTime = timestampMilliseconds(request.timestamp);
    const sleepId = randomUUID();
    const state = await this.store.registerTestServiceSleep(sleepId, targetTime, Date.now());
    if (!state) throw new RpcError(status.UNAVAILABLE, 'TestService clock has not been initialized');
    try {
      if (targetTime > state.currentTime) await this.waitForTime(targetTime, cancelled, signal);
      return {};
    } finally {
      await this.store.removeTestServiceSleep(sleepId);
    }
  }

  private async unlockTimeSkippingWithSleep(
    request: ApiRequest<Temporal.api.testservice.v1.ISleepRequest>,
    cancelled: () => boolean,
    signal?: AbortSignal,
  ): Promise<Record<string, never>> {
    const durationMs = sleepDurationMilliseconds(request.duration);
    const sleepId = randomUUID();
    const registration = await this.store.createTestServiceSleep(sleepId, durationMs, Date.now(), true);
    if (!registration) throw new RpcError(status.FAILED_PRECONDITION, 'Time skipping is already unlocked');
    const operationErrors: unknown[] = [];
    try {
      await this.waitForTime(registration.targetTime, cancelled, signal);
    } catch (error) {
      operationErrors.push(error);
    }
    try {
      await this.store.removeTestServiceSleep(sleepId);
    } catch (error) {
      operationErrors.push(error);
    }
    let clockInitialized = false;
    try {
      clockInitialized = Boolean(await this.store.lockTestServiceTimeSkipping(Date.now()));
    } catch (error) {
      operationErrors.push(error);
    }
    if (operationErrors.length === 1) throw operationErrors[0];
    if (operationErrors.length > 1) {
      throw new AggregateError(operationErrors, 'Time skipping sleep and cleanup failed');
    }
    if (!clockInitialized) throw new RpcError(status.UNAVAILABLE, 'TestService clock has not been initialized');
    return {};
  }

  private async sleepFor(
    durationMs: number,
    cancelled: () => boolean,
    unlockTimeSkipping: boolean,
    signal: AbortSignal,
  ): Promise<void> {
    const sleepId = randomUUID();
    const registration = await this.store.createTestServiceSleep(sleepId, durationMs, Date.now(), unlockTimeSkipping);
    if (!registration) throw new RpcError(status.UNAVAILABLE, 'TestService clock has not been initialized');
    try {
      await this.waitForTime(registration.targetTime, cancelled, signal);
    } finally {
      await this.store.removeTestServiceSleep(sleepId);
    }
  }

  private async waitForTime(targetTime: number, cancelled: () => boolean, signal?: AbortSignal): Promise<void> {
    for (;;) {
      if (cancelled() || signal?.aborted) throw new RpcError(status.CANCELLED, 'TestService sleep was cancelled');
      const state = await this.store.getTestServiceTimeSkippingState(Date.now());
      if (!state) throw new RpcError(status.UNAVAILABLE, 'TestService clock has not been initialized');
      if (state.currentTime >= targetTime) return;
      await waitForTimeout(25, signal);
    }
  }

  private async getCurrentTime(): Promise<{ time: ReturnType<typeof timestamp> }> {
    const state = await this.store.getTestServiceTimeSkippingState(Date.now());
    if (!state) throw new RpcError(status.UNAVAILABLE, 'TestService clock has not been initialized');
    return { time: timestamp(state.currentTime) };
  }
}
