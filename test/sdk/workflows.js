const {
  ActivityCancellationType, CancellationScope, ChildWorkflowCancellationType, NexusOperationCancellationType, allHandlersFinished, condition, continueAsNew,
  createNexusServiceClient, defineQuery, defineSignal, defineUpdate, executeChild, getExternalWorkflowHandle, isCancellation, proxyActivities, proxyLocalActivities,
  setHandler, sleep, startChild, workflowInfo,
} = require('@temporalio/workflow');
const { ApplicationFailure } = require('@temporalio/common');
const { greetings } = require('./nexus-service');

const { attemptActivity } = proxyActivities({
  startToCloseTimeout: '5s', retry: { initialInterval: '100ms', maximumAttempts: 3 },
});
const { localEcho } = proxyLocalActivities({ startToCloseTimeout: '5s' });
const { failActivity } = proxyActivities({
  startToCloseTimeout: '5s', retry: { maximumAttempts: 3, initialInterval: '100ms' },
});
const { unpolledActivity } = proxyActivities({
  taskQueue: 'unpolled-reference', scheduleToStartTimeout: '1s', startToCloseTimeout: '5s',
  retry: { maximumAttempts: 1 },
});
const { longActivity } = proxyActivities({
  startToCloseTimeout: '10s', heartbeatTimeout: '2s',
  cancellationType: ActivityCancellationType.WAIT_CANCELLATION_COMPLETED,
  retry: { maximumAttempts: 1 },
});
const approve = defineSignal('approve');
const state = defineQuery('state');
const add = defineUpdate('add');
const go = defineSignal('go');
const stop = defineSignal('stop');
const change = defineUpdate('change');

exports.child = async value => value * 2;

exports.integration = async (phase = 0) => {
  if (phase === 1) return 'finished';
  let value = 0;
  let approved = false;
  setHandler(approve, () => { approved = true; });
  setHandler(state, () => ({ value, approved }));
  setHandler(add, amount => { value += amount; return value; });
  const result = await attemptActivity();
  await sleep('100ms');
  await condition(() => approved);
  const doubled = await executeChild('child', { args: [value], workflowId: `${workflowInfo().workflowId}-child` });
  if (result !== 'ok' || doubled !== 14) throw ApplicationFailure.create({ message: 'Unexpected workflow result' });
  return await continueAsNew(1);
};

exports.localAndTimer = async () => {
  const result = await localEcho('hello');
  await sleep('50ms');
  return result;
};

exports.retryWorkflow = async () => {
  if (workflowInfo().attempt === 1) throw ApplicationFailure.create({ message: 'Retry workflow' });
  return workflowInfo().attempt;
};

exports.failedWorkflow = async () => {
  throw ApplicationFailure.nonRetryable('Payment declined', 'Declined', { code: 42 });
};

exports.failedActivityFlow = async () => {
  try {
    await failActivity();
    throw new Error('Activity unexpectedly succeeded');
  } catch (error) {
    if (error.name !== 'ActivityFailure') throw error;
    return { name: error.name, cause: error.cause?.name, type: error.cause?.type,
      details: error.cause?.details, retryState: error.retryState };
  }
};

exports.unpolledActivityFlow = async () => {
  try {
    await unpolledActivity();
    throw new Error('Activity unexpectedly succeeded');
  } catch (error) {
    if (error.name !== 'ActivityFailure') throw error;
    return { name: error.name, cause: error.cause?.name,
      timeoutType: error.cause?.timeoutType, retryState: error.retryState };
  }
};

exports.failedChild = async () => {
  throw ApplicationFailure.nonRetryable('Child declined', 'ChildDeclined', { code: 17 });
};

exports.failedChildFlow = async () => {
  try {
    await executeChild('failedChild', { workflowId: `${workflowInfo().workflowId}-child` });
    throw new Error('Child unexpectedly succeeded');
  } catch (error) {
    if (error.name !== 'ChildWorkflowFailure') throw error;
    return { name: error.name, cause: error.cause?.name, type: error.cause?.type,
      details: error.cause?.details, retryState: error.retryState };
  }
};

exports.cancelFlow = async () => {
  try {
    await CancellationScope.cancellable(() => sleep('1h'));
  } catch (error) {
    if (isCancellation(error)) return 'cancelled cleanly';
    throw error;
  }
};

exports.signalFlow = async () => {
  let ready = false;
  setHandler(go, () => { ready = true; });
  setHandler(state, () => ready);
  await condition(() => ready);
  return 'signaled';
};

exports.cancelActivity = async () => {
  const scope = new CancellationScope();
  setHandler(stop, () => scope.cancel());
  try {
    await scope.run(() => longActivity());
  } catch (error) {
    if (isCancellation(error)) return 'activity cancelled';
    throw error;
  }
};

exports.cancelTimer = async () => {
  const scope = new CancellationScope();
  setHandler(stop, () => scope.cancel());
  setHandler(state, () => 'ready');
  try {
    await scope.run(() => sleep('1h'));
  } catch (error) {
    if (isCancellation(error)) return 'timer cancelled';
    throw error;
  }
};

exports.waitingChild = async () => {
  try {
    await condition(() => false);
  } catch (error) {
    if (isCancellation(error)) await CancellationScope.nonCancellable(() => sleep('50ms'));
    throw error;
  }
};

exports.cancelChild = async () => {
  const scope = new CancellationScope();
  let ready = false;
  setHandler(stop, () => scope.cancel());
  setHandler(state, () => ready);
  try {
    await scope.run(async () => {
      const child = await startChild('waitingChild', {
        workflowId: `${workflowInfo().workflowId}-child`,
        cancellationType: ChildWorkflowCancellationType.WAIT_CANCELLATION_COMPLETED,
      });
      ready = true;
      return await child.result();
    });
  } catch (error) {
    if (isCancellation(error)) return 'child cancelled';
    throw error;
  }
};

exports.asyncUpdates = async () => {
  let value = 0;
  let done = false;
  setHandler(stop, () => { done = true; });
  setHandler(state, () => value);
  setHandler(change, async amount => {
    await sleep('100ms');
    value += amount;
    return value;
  }, {
    validator(amount) {
      if (amount <= 0) throw ApplicationFailure.nonRetryable('Amount must be positive');
    },
  });
  await condition(() => done);
  await condition(allHandlersFinished);
  return value;
};

exports.durableUpdate = async () => {
  let released = false;
  let value = 0;
  setHandler(stop, () => { released = true; });
  setHandler(state, () => value);
  setHandler(change, async amount => {
    await condition(() => released);
    value += amount;
    return value;
  });
  await condition(() => released);
  await condition(allHandlersFinished);
  return value;
};

exports.externalReceiver = async () => {
  let received = '';
  setHandler(go, value => { received = value; });
  setHandler(state, () => received);
  try {
    await condition(() => false);
  } catch (error) {
    if (isCancellation(error)) return received;
    throw error;
  }
};

exports.externalSender = async targetId => {
  const target = getExternalWorkflowHandle(targetId);
  await target.signal(go, 'delivered');
  await target.cancel();
  const missing = getExternalWorkflowHandle(`${targetId}-missing`);
  const failures = [];
  for (const operation of [() => missing.signal(go, 'unused'), () => missing.cancel()]) {
    try {
      await operation();
      failures.push(false);
    } catch {
      failures.push(true);
    }
  }
  return failures;
};

exports.nexusGreeting = async name => {
  const client = createNexusServiceClient({ service: greetings, endpoint: 'greetings-endpoint' });
  return await client.executeOperation('greet', name, { scheduleToCloseTimeout: '10s' });
};

exports.nexusGreetingAsync = async name => {
  const client = createNexusServiceClient({ service: greetings, endpoint: 'greetings-endpoint' });
  return await client.executeOperation('greetAsync', name, { scheduleToCloseTimeout: '10s' });
};

exports.nexusBacking = async name => {
  await sleep('100ms');
  return `Hello, ${name}`;
};

exports.nexusWaitingBacking = async () => {
  await condition(() => false);
};

exports.nexusFailingBacking = async () => {
  await sleep('100ms');
  throw ApplicationFailure.nonRetryable('Greeting failed', 'GreetingFailure', { code: 42 });
};

exports.nexusFailure = async () => {
  const client = createNexusServiceClient({ service: greetings, endpoint: 'greetings-endpoint' });
  try {
    await client.executeOperation('fail', 'failure', { scheduleToCloseTimeout: '10s' });
  } catch (error) {
    return { name: error.name, cause: error.cause?.name, type: error.cause?.type, details: error.cause?.details };
  }
};

exports.cancelNexus = async name => {
  const scope = new CancellationScope();
  let ready = false;
  setHandler(stop, () => scope.cancel());
  setHandler(state, () => ready);
  const client = createNexusServiceClient({ service: greetings, endpoint: 'greetings-endpoint' });
  try {
    await scope.run(async () => {
      const operation = await client.startOperation('wait', name, {
        scheduleToCloseTimeout: '20s', cancellationType: NexusOperationCancellationType.WAIT_CANCELLATION_COMPLETED,
      });
      ready = true;
      await operation.result();
    });
  } catch (error) {
    if (isCancellation(error)) return 'nexus cancelled';
    throw error;
  }
};
