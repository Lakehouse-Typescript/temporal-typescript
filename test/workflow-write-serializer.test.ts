import assert from 'node:assert/strict';
import { test } from 'node:test';
import { WorkflowWriteSerializer } from '../src/history/workflow-write-serializer.js';
import { temporal } from '../src/temporal-proto.js';
import { startInProcessService } from './support/in-process-service.js';

const { CommandType, EventType } = temporal.api.enums.v1;

const sleep = (ms: number) => new Promise(resolve => setTimeout(resolve, ms));

test('cycles on one workflow run one at a time, in arrival order', async () => {
  const serializer = new WorkflowWriteSerializer();
  const target = { namespaceId: 'ns', workflowId: 'w' };
  const log: string[] = [];
  let running = 0;
  const cycle = (name: string, ms: number) => serializer.run(target, async () => {
    running += 1;
    assert.equal(running, 1, `${name} ran alone`);
    log.push(`${name} start`);
    await sleep(ms);
    log.push(`${name} end`);
    running -= 1;
    return name;
  });
  assert.deepEqual(await Promise.all([cycle('a', 20), cycle('b', 1), cycle('c', 5)]), ['a', 'b', 'c']);
  assert.deepEqual(log, ['a start', 'a end', 'b start', 'b end', 'c start', 'c end']);
  assert.equal(serializer.activeWorkflows, 0);
});

test('different workflows, and the same workflow ID in another namespace, do not wait for each other', async () => {
  const serializer = new WorkflowWriteSerializer();
  let releaseFirst!: () => void;
  const first = serializer.run({ namespaceId: 'ns', workflowId: 'w' }, () => new Promise<void>(resolve => { releaseFirst = resolve; }));
  await serializer.run({ namespaceId: 'ns', workflowId: 'other' }, async () => undefined);
  await serializer.run({ namespaceId: 'other-ns', workflowId: 'w' }, async () => undefined);
  releaseFirst();
  await first;
});

test('a failing cycle releases the workflow for the next one', async () => {
  const serializer = new WorkflowWriteSerializer();
  const target = { namespaceId: 'ns', workflowId: 'w' };
  const failed = serializer.run(target, async () => { throw new Error('conflict'); });
  const next = serializer.run(target, async () => 'ran');
  await assert.rejects(failed, /conflict/);
  assert.equal(await next, 'ran');
  assert.equal(serializer.activeWorkflows, 0);
});

test('a cycle that calls another operation on the same workflow does not wait for itself', async () => {
  const serializer = new WorkflowWriteSerializer();
  const target = { namespaceId: 'ns', workflowId: 'w' };
  const nested = await serializer.run(target, () => serializer.run(target, async () => 'nested'));
  assert.equal(nested, 'nested');
});

test('a burst of signals during a workflow task completion neither fails the completion nor any signal', async () => {
  // Every store call answers 2 ms late, as a networked database would, so the completion's reads go stale while the
  // signals commit.
  const harness = await startInProcessService(store => new Proxy(store, {
    get(target, property, receiver) {
      const value: unknown = Reflect.get(target, property, receiver);
      if (typeof value !== 'function') return value;
      return (...args: unknown[]) => {
        const result: unknown = value.apply(target, args);
        return result instanceof Promise ? result.then(async resolved => { await sleep(2); return resolved; }) : result;
      };
    },
  }));
  try {
    const namespace = 'signal-burst';
    await harness.rpc('registerNamespace', { namespace, workflowExecutionRetentionPeriod: { seconds: 86_400 } });
    await harness.rpc('startWorkflowExecution', {
      namespace, workflowId: 'hot', workflowType: { name: 'workflow' }, taskQueue: { name: 'queue' },
      requestId: 'start-hot', identity: 'test',
    });
    const task = await harness.rpc('pollWorkflowTaskQueue', { namespace, taskQueue: { name: 'queue' }, identity: 'worker' });
    const deadline = () => new Date(Date.now() + 30_000);
    // Without per-workflow serialization every signal appended between the completion's read and its commit makes
    // the commit conflict; forty of them exhaust the completion's retries.
    const signals = Array.from({ length: 40 }, (_, index) => sleep(index * 3).then(() => harness.rpc('signalWorkflowExecution', {
      namespace, workflowExecution: { workflowId: 'hot' }, signalName: `signal-${index}`,
      requestId: `signal-${index}`, identity: 'test',
    }, deadline())));
    const completion = harness.rpc('respondWorkflowTaskCompleted', {
      namespace, taskToken: task.taskToken, identity: 'worker', commands: [],
    }, deadline());
    const results = await Promise.allSettled([completion, ...signals]);
    assert.deepEqual(results.filter(result => result.status === 'rejected').map(result => String(result.reason)), []);
    const history = await harness.rpc('getWorkflowExecutionHistory', { namespace, execution: { workflowId: 'hot' } });
    const types = (history.history.events as Array<{ eventType: number }>).map(event => Number(event.eventType));
    assert.equal(types.filter(type => type === EventType.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED).length, 40);
    assert.equal(types.filter(type => type === EventType.EVENT_TYPE_WORKFLOW_TASK_COMPLETED).length, 1);
  } finally {
    await harness.close();
  }
});

test('a timer that comes due during a burst of signals fires in that pass', async () => {
  // Every store call answers 2 ms late, so without the workflow's write turn each signal commit lands inside the
  // timer's read-modify-write and the timer loses every re-run, waiting out its 30 s lease.
  const harness = await startInProcessService(store => new Proxy(store, {
    get(target, property, receiver) {
      const value: unknown = Reflect.get(target, property, receiver);
      if (typeof value !== 'function') return value;
      return (...args: unknown[]) => {
        const result: unknown = value.apply(target, args);
        return result instanceof Promise ? result.then(async resolved => { await sleep(2); return resolved; }) : result;
      };
    },
  }));
  try {
    const namespace = 'timer-burst';
    await harness.rpc('registerNamespace', { namespace, workflowExecutionRetentionPeriod: { seconds: 86_400 } });
    await harness.rpc('startWorkflowExecution', {
      namespace, workflowId: 'hot', workflowType: { name: 'workflow' }, taskQueue: { name: 'queue' },
      requestId: 'start-hot', identity: 'test',
    });
    const task = await harness.rpc('pollWorkflowTaskQueue', { namespace, taskQueue: { name: 'queue' }, identity: 'worker' });
    await harness.rpc('respondWorkflowTaskCompleted', {
      namespace, taskToken: task.taskToken, identity: 'worker',
      commands: [{ commandType: CommandType.COMMAND_TYPE_START_TIMER, startTimerCommandAttributes: { timerId: 'timer', startToFireTimeout: { nanos: 200_000_000 } } }],
    });
    await sleep(300);
    const signals = Array.from({ length: 40 }, (_, index) => sleep(index * 3).then(() => harness.rpc('signalWorkflowExecution', {
      namespace, workflowExecution: { workflowId: 'hot' }, signalName: `signal-${index}`, identity: 'test',
    }, new Date(Date.now() + 30_000))));
    await sleep(5);
    await harness.service.processDueTimers();
    const results = await Promise.allSettled(signals);
    assert.deepEqual(results.filter(result => result.status === 'rejected').map(result => String(result.reason)), []);
    const history = await harness.rpc('getWorkflowExecutionHistory', { namespace, execution: { workflowId: 'hot' } });
    const types = (history.history.events as Array<{ eventType: number }>).map(event => Number(event.eventType));
    assert.equal(types.filter(type => type === EventType.EVENT_TYPE_TIMER_FIRED).length, 1, 'the timer fired in the pass');
    assert.equal(types.filter(type => type === EventType.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED).length, 40);
  } finally {
    await harness.close();
  }
});
