import assert from 'node:assert/strict';
import { test } from 'node:test';
import { EventType, historyEvent } from '../src/history/events.js';
import { temporal } from '../src/temporal-proto.js';

const { HistoryEvent } = temporal.api.history.v1;
const { Outcome } = temporal.api.update.v1;

function oneofSetterName(message: object, oneof: string): string | undefined {
  return Object.getOwnPropertyDescriptor(Object.getPrototypeOf(message) as object, oneof)?.set?.name;
}

test('message constructors use the replacement oneof setters', () => {
  // A constructor built before src/temporal-proto.ts installed the setter would still use protobufjs's own.
  assert.equal(oneofSetterName(HistoryEvent.create({}), 'attributes'), 'setLargeOneof');
  assert.equal(oneofSetterName(Outcome.create({}), 'value'), 'setSmallOneof');
});

test('setting a large oneof removes the field it held before and keeps the others', () => {
  const event = HistoryEvent.fromObject({
    eventId: 3,
    workflowExecutionStartedEventAttributes: { workflowType: { name: 'w' } },
  });
  event.workflowExecutionCompletedEventAttributes = {};
  event.attributes = 'workflowExecutionCompletedEventAttributes';
  assert.equal(event.attributes, 'workflowExecutionCompletedEventAttributes');
  assert.equal(Object.hasOwn(event, 'workflowExecutionStartedEventAttributes'), false);
  assert.equal(Object.hasOwn(event, 'workflowExecutionCompletedEventAttributes'), true);
  assert.equal(Number(event.eventId), 3);
});

test('setting a small oneof removes the field it held before', () => {
  const outcome = Outcome.create({ success: { payloads: [] } });
  outcome.failure = { message: 'failed' };
  outcome.value = 'failure';
  assert.equal(outcome.value, 'failure');
  assert.equal(Object.hasOwn(outcome, 'success'), false);
  assert.equal(outcome.failure?.message, 'failed');
});

test('a decoded event keeps only the attributes on the wire', () => {
  const encoded = historyEvent(7, EventType.EVENT_TYPE_TIMER_FIRED, 'timerFiredEventAttributes', {
    timerId: 't', startedEventId: 5,
  }, 1_700_000_000_000);
  const decoded = HistoryEvent.decode(encoded);
  assert.equal(decoded.attributes, 'timerFiredEventAttributes');
  assert.equal(decoded.timerFiredEventAttributes?.timerId, 't');
  assert.deepEqual(Object.keys(decoded).filter(key => key.endsWith('EventAttributes')), ['timerFiredEventAttributes']);
});
