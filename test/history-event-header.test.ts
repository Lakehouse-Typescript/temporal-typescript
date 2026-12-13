import assert from 'node:assert/strict';
import { test } from 'node:test';
import { temporal } from '../src/temporal-proto.js';
import {
  decodeHistoryEvent,
  EventType,
  historyEvent,
  historyEventHeader,
  rememberHistoryEventHeader,
  signalRequestId,
} from '../src/history/events.js';

/** Encodes a HistoryEvent from plain numbers; protobufjs accepts numbers for int64 fields at runtime. */
function encodeEvent(fields: { eventId: number; eventType: number; version?: number; taskId?: number }): Uint8Array {
  const HistoryEvent = temporal.api.history.v1.HistoryEvent;
  return HistoryEvent.encode(HistoryEvent.fromObject(fields)).finish();
}

function fullDecode(data: Uint8Array): { eventId: number; eventType: number } {
  const event = decodeHistoryEvent(data);
  return { eventId: Number(event.eventId), eventType: event.eventType };
}

test('the wire-format header scan agrees with a full decode', () => {
  const samples = [
    historyEvent(1, EventType.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED, 'workflowExecutionStartedEventAttributes', {
      workflowType: { name: 'x'.repeat(300) }, input: { payloads: [{ data: new Uint8Array(70_000) }] },
    }),
    historyEvent(2 ** 40 + 7, EventType.EVENT_TYPE_TIMER_STARTED, 'timerStartedEventAttributes', { timerId: 't' }),
    historyEvent(0, 0, 'workflowTaskScheduledEventAttributes', {}),
    encodeEvent({ eventId: 9, eventType: 52, version: 1234567, taskId: 99 }),
    new Uint8Array(),
  ];
  for (const data of samples) assert.deepEqual(historyEventHeader(data), fullDecode(data));
});

test('a repeated scalar field resolves to its last occurrence, as protobuf decoding does', () => {
  const first = encodeEvent({ eventId: 1, eventType: 10 });
  const second = encodeEvent({ eventId: 2, eventType: 11 });
  const concatenated = new Uint8Array([...first, ...second]);
  assert.deepEqual(historyEventHeader(concatenated), { eventId: 2, eventType: 11 });
  assert.deepEqual(historyEventHeader(concatenated), fullDecode(concatenated));
});

test('truncated input falls back to the full decoder and fails the same way', () => {
  const data = historyEvent(5, EventType.EVENT_TYPE_TIMER_FIRED, 'timerFiredEventAttributes', { timerId: 'abc' });
  const truncated = data.subarray(0, data.length - 2);
  assert.throws(() => historyEventHeader(truncated));
  assert.throws(() => decodeHistoryEvent(truncated));
});

test('signalRequestId reads a signal\'s request ID and remembers it only for cached event bytes', () => {
  const signal = (requestId?: string) => historyEvent(5, EventType.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED,
    'workflowExecutionSignaledEventAttributes', { signalName: 's', ...(requestId === undefined ? {} : { requestId }) });
  assert.equal(signalRequestId(signal('req-1')), 'req-1');
  assert.equal(signalRequestId(signal()), '');
  assert.equal(signalRequestId(historyEvent(6, EventType.EVENT_TYPE_TIMER_STARTED, 'timerStartedEventAttributes', {
    timerId: 't',
  })), '');

  // Same-length IDs, so the bytes can be swapped in place to observe whether an answer was remembered.
  const cached = signal('req-a');
  const replacement = signal('req-b');
  rememberHistoryEventHeader(cached, historyEventHeader(cached));
  assert.equal(signalRequestId(cached), 'req-a');
  cached.set(replacement);
  assert.equal(signalRequestId(cached), 'req-a', 'cached event bytes are decoded for this once');

  const uncached = signal('req-a');
  assert.equal(signalRequestId(uncached), 'req-a');
  uncached.set(replacement);
  assert.equal(signalRequestId(uncached), 'req-b', 'bytes the cache does not hold are read again');
});
