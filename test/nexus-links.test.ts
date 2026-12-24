import assert from 'node:assert/strict';
import { createServer } from 'node:http';
import type { AddressInfo } from 'node:net';
import { test } from 'node:test';
import { nexusExternalAllowedAddressesVariable } from '../src/history/nexus/nexus-http.js';
import { linksFromNexusLinks, nexusLinksFromLinks } from '../src/history/nexus/nexus-links.js';
import { temporal } from '../src/temporal-proto.js';
import type { RpcResponse } from './support/in-process-service.js';
import { command, CommandType, enums, EventType, withDriver, type WorkflowDriver } from './support/workflow-driver.js';

/**
 * Links tie a Nexus operation in the caller's history to what its handler started, and the reverse. The URLs asserted
 * here are the ones Temporal's server (`components/nexusoperations/link_converter.go`) and SDKs write and read.
 */

const workflowEventType = 'temporal.api.common.v1.Link.WorkflowEvent';
const startedReference = 'eventID=1&eventType=WorkflowExecutionStarted&referenceType=EventReference';

function createEndpoint(driver: WorkflowDriver, name: string, target: Record<string, unknown>): string {
  const id = `${name}-id`;
  assert.equal(driver.harness.store.createNexusEndpoint({
    id, name, version: 1, createdAt: Date.now(), updatedAt: null,
    endpointData: temporal.api.nexus.v1.Endpoint.encode({ id, spec: { name, target } }).finish(),
  }), true);
  return id;
}

async function scheduleOperation(driver: WorkflowDriver, workflowId: string, endpoint: string): Promise<string> {
  const { runId } = await driver.startAndComplete(workflowId, [{
    commandType: CommandType.COMMAND_TYPE_SCHEDULE_NEXUS_OPERATION,
    scheduleNexusOperationCommandAttributes: { endpoint, service: 'svc', operation: 'op' },
  }]);
  return runId;
}

const pollOperation = (driver: WorkflowDriver): Promise<RpcResponse> =>
  driver.rpc('pollNexusTaskQueue', { taskQueue: { name: 'handlers' }, identity: 'handler' });

async function eventLinks(driver: WorkflowDriver, workflowId: string, eventType: number): Promise<unknown[]> {
  const event = (await driver.history(workflowId)).find(item => Number(item.eventType) === eventType);
  assert.ok(event, `${workflowId} has the event`);
  return nexusLinksFromLinks(event.links).map(link => link.url);
}

test('Temporal links convert to the URLs of Temporal\'s server and SDKs, and back', () => {
  const { EVENT_TYPE_NEXUS_OPERATION_SCHEDULED, EVENT_TYPE_WORKFLOW_EXECUTION_OPTIONS_UPDATED } = EventType;
  const run = { namespace: 'ns', workflowId: 'a/b c?%', runId: 'run' };
  const cases = [
    [{ workflowEvent: { ...run, eventRef: { eventId: 5, eventType: EVENT_TYPE_NEXUS_OPERATION_SCHEDULED } } }, 'WorkflowEvent',
      'workflows/a%2Fb%20c%3F%25/run/history?eventID=5&eventType=NexusOperationScheduled&referenceType=EventReference'],
    [{ workflowEvent: { ...run, eventRef: { eventId: 0, eventType: EVENT_TYPE_NEXUS_OPERATION_SCHEDULED } } }, 'WorkflowEvent',
      'workflows/a%2Fb%20c%3F%25/run/history?eventType=NexusOperationScheduled&referenceType=EventReference'],
    [{ workflowEvent: { ...run,
      requestIdRef: { requestId: 'r 1&', eventType: EVENT_TYPE_WORKFLOW_EXECUTION_OPTIONS_UPDATED } } }, 'WorkflowEvent',
    'workflows/a%2Fb%20c%3F%25/run/history?eventType=WorkflowExecutionOptionsUpdated&referenceType=RequestIdReference&requestID=r+1%26'],
    [{ workflow: { ...run, reason: 'a query' } }, 'Workflow', 'workflows/a%2Fb%20c%3F%25/run?reason=a+query'],
    [{ nexusOperation: { namespace: 'ns', operationId: 'op', runId: 'run' } }, 'NexusOperation', 'nexus-operations/op/run/details'],
    [{ activity: { namespace: 'ns', activityId: 'act', runId: 'run' } }, 'Activity', 'activities/act/run/details'],
  ] as const;
  for (const [link, type, path] of cases) {
    const converted = nexusLinksFromLinks([link]);
    assert.deepEqual(converted, [{ url: `temporal:///namespaces/ns/${path}`, type: `temporal.api.common.v1.Link.${type}` }]);
    assert.deepEqual(linksFromNexusLinks(converted), [link]);
  }
  assert.equal(linksFromNexusLinks([{ type: workflowEventType, url:
    'temporal:///namespaces/ns/workflows/w/r/history?eventType=EVENT_TYPE_TIMER_FIRED&referenceType=EventReference' }]).length, 1);
});

test('links that cannot be read are skipped and leave the others in place', () => {
  const url = `temporal:///namespaces/ns/workflows/w/r/history?${startedReference}`;
  const good = { type: workflowEventType, url };
  const bad = [
    { type: 'example.Link', url },
    { type: workflowEventType, url: url.replace('temporal:', 'https:') },
    { type: workflowEventType, url: url.replace('/history', '') },
    { type: workflowEventType, url: url.replace('/w/', '//') },
    { type: workflowEventType, url: url.replace('/w/', '/%zz/') },
    { type: workflowEventType, url: url.replace('EventReference', 'Other') },
    { type: workflowEventType, url: url.replace('WorkflowExecutionStarted', 'NoSuchEvent') },
    { type: workflowEventType, url: url.replace('eventID=1', 'eventID=x') },
    {},
  ];
  assert.equal(linksFromNexusLinks([...bad, good]).length, 1);
  assert.deepEqual(linksFromNexusLinks(null), []);
});

test('an operation and the workflow its handler started are linked to each other', async () => {
  await withDriver('nexus-links', async driver => {
    createEndpoint(driver, 'worker', { worker: { namespace: driver.namespace, taskQueue: 'handlers' } });
    const callerRunId = await scheduleOperation(driver, 'caller', 'worker');
    const task = await pollOperation(driver);
    const { links, callback, callbackHeader } = task.request.startOperation;
    assert.deepEqual(links.map((link: RpcResponse) => ({ url: link.url, type: link.type })), [{
      url: `temporal:///namespaces/nexus-links/workflows/caller/${callerRunId}/history` +
        '?eventID=5&eventType=NexusOperationScheduled&referenceType=EventReference',
      type: workflowEventType,
    }]);

    // As an SDK does: the caller's link goes on the handler workflow, and the start response's link back to the caller.
    const callerLinks = linksFromNexusLinks(links);
    const started = await driver.startRaw('handler', {
      links: callerLinks, completionCallbacks: [{ nexus: { url: callback, header: callbackHeader }, links: callerLinks }],
    });
    await driver.rpc('respondNexusTaskCompleted', {
      taskToken: task.taskToken, identity: 'handler', response: { startOperation: { asyncSuccess: {
        operationToken: 'token', links: [...nexusLinksFromLinks([started.link]), { url: 'https://example.com', type: 'other' }],
      } } },
    });
    assert.deepEqual(await eventLinks(driver, 'caller', EventType.EVENT_TYPE_NEXUS_OPERATION_STARTED),
      [`temporal:///namespaces/nexus-links/workflows/handler/${started.runId}/history?${startedReference}`]);
  });
});

test('a synchronous result records the handler\'s links on the completed event', async () => {
  await withDriver('nexus-links', async driver => {
    createEndpoint(driver, 'worker', { worker: { namespace: driver.namespace, taskQueue: 'handlers' } });
    await scheduleOperation(driver, 'caller', 'worker');
    const url = `temporal:///namespaces/nexus-links/workflows/signaled/run/history?${startedReference}`;
    await driver.rpc('respondNexusTaskCompleted', {
      taskToken: (await pollOperation(driver)).taskToken, identity: 'handler',
      response: { startOperation: { syncSuccess: { links: [{ url, type: workflowEventType }] } } },
    });
    assert.deepEqual(await eventLinks(driver, 'caller', EventType.EVENT_TYPE_NEXUS_OPERATION_COMPLETED), [url]);
  });
});

test('a workflow that closes before its handler answers still links the operation to it', async () => {
  await withDriver('nexus-links', async driver => {
    createEndpoint(driver, 'worker', { worker: { namespace: driver.namespace, taskQueue: 'handlers' } });
    for (const attached of [false, true]) {
      const [caller, handler] = [`caller-${attached}`, `handler-${attached}`];
      await scheduleOperation(driver, caller, 'worker');
      const { callback, callbackHeader } = (await pollOperation(driver)).request.startOperation;
      const completionCallbacks = [{ nexus: { url: callback, header: { ...callbackHeader, 'nexus-operation-token': 'token' } } }];
      const runId = await driver.start(handler, attached ? {} : { completionCallbacks });
      if (attached) {
        await driver.startRaw(handler, {
          requestId: 'attached-request', completionCallbacks,
          workflowIdConflictPolicy: enums.WorkflowIdConflictPolicy.WORKFLOW_ID_CONFLICT_POLICY_USE_EXISTING,
          onConflictOptions: { attachRequestId: true, attachCompletionCallbacks: true },
        });
      }
      await driver.completeWorkflowTask(await driver.pollWorkflowTask(`${handler}-queue`), [command.completeWorkflow('done')]);
      await driver.harness.service.processDueTimers();
      const reference = attached
        ? 'eventType=WorkflowExecutionOptionsUpdated&referenceType=RequestIdReference&requestID=attached-request' : startedReference;
      assert.deepEqual(await eventLinks(driver, caller, EventType.EVENT_TYPE_NEXUS_OPERATION_STARTED),
        [`temporal:///namespaces/nexus-links/workflows/${handler}/${runId}/history?${reference}`]);
    }
  });
});

test('a standalone operation links its handler to the operation', async () => {
  await withDriver('nexus-links', async driver => {
    createEndpoint(driver, 'worker', { worker: { namespace: driver.namespace, taskQueue: 'handlers' } });
    const { runId } = await driver.rpc('startNexusOperationExecution', {
      operationId: 'charge/1', endpoint: 'worker', service: 'svc', operation: 'op', requestId: 'request',
      scheduleToCloseTimeout: { seconds: 60 },
    });
    assert.deepEqual((await pollOperation(driver)).request.startOperation.links.map((link: RpcResponse) => link.url),
      [`temporal:///namespaces/nexus-links/nexus-operations/charge%2F1/${runId}/details`]);
  });
});

test('an external endpoint receives the caller\'s link and its own links are recorded', async t => {
  const received: Array<string | string[] | undefined> = [];
  const answers: Array<{ status: number; body: string; link: string }> = [];
  const server = createServer((request, response) => {
    received.push(request.headers['nexus-link']);
    const answer = answers.shift()!;
    request.resume().on('end', () => response.writeHead(answer.status, {
      'content-type': 'application/json', 'nexus-link': answer.link,
    }).end(answer.body));
  });
  await new Promise<void>(resolve => server.listen(0, '127.0.0.1', resolve));
  t.after(() => new Promise(resolve => server.close(resolve)));
  const previous = process.env[nexusExternalAllowedAddressesVariable];
  process.env[nexusExternalAllowedAddressesVariable] = '127.0.0.1:*';
  t.after(() => {
    if (previous === undefined) delete process.env[nexusExternalAllowedAddressesVariable];
    else process.env[nexusExternalAllowedAddressesVariable] = previous;
  });
  const url = `temporal:///namespaces/remote/workflows/w/r/history?${startedReference}`;
  const link = `<${url}>; type="${workflowEventType}"`;
  await withDriver('nexus-links', async driver => {
    createEndpoint(driver, 'external', { external: { url: `http://127.0.0.1:${(server.address() as AddressInfo).port}` } });
    for (const [workflowId, answer, eventType, expected] of [
      ['async', { status: 201, body: '{"token":"t","state":"running"}', link }, EventType.EVENT_TYPE_NEXUS_OPERATION_STARTED, [url]],
      ['sync', { status: 200, body: '{}', link }, EventType.EVENT_TYPE_NEXUS_OPERATION_COMPLETED, [url]],
      ['malformed', { status: 200, body: '{}', link: '<broken' }, EventType.EVENT_TYPE_NEXUS_OPERATION_COMPLETED, []],
    ] as const) {
      answers.push(answer);
      const runId = await scheduleOperation(driver, workflowId, 'external');
      await driver.harness.service.processDueTimers();
      assert.equal(received.at(-1), `<temporal:///namespaces/nexus-links/workflows/${workflowId}/${runId}/history` +
        `?eventID=5&eventType=NexusOperationScheduled&referenceType=EventReference>; type="${workflowEventType}"`);
      assert.deepEqual(await eventLinks(driver, workflowId, eventType), expected, workflowId);
    }
  });
});

test('an operation started over HTTP carries links both ways and cannot set the server\'s own fields', async () => {
  await withDriver('nexus-links', async driver => {
    const id = createEndpoint(driver, 'worker', { worker: { namespace: driver.namespace, taskQueue: 'handlers' } });
    const send = (headers: Record<string, string>) => driver.harness.service.handleNexusHttpRequest(id, 'svc', 'op', false,
      new URL(`http://frontend/nexus/endpoints/${id}/services/svc/op`), { 'request-timeout': '5s', ...headers }, Buffer.from('{}'));
    assert.equal((await send({ 'nexus-link': '<broken' })).statusCode, 400);

    const handlerUrl = `temporal:///namespaces/nexus-links/workflows/h/r/history?${startedReference}`;
    const links = [{ url: handlerUrl, type: workflowEventType }];
    for (const [result, statusCode] of [
      [{ asyncSuccess: { operationToken: 'token', links } }, 201], [{ syncSuccess: { links } }, 200],
    ] as const) {
      const response = send({
        'nexus-link': '<https://caller.example/run?a=1,2>; type="example.Run"',
        '__temporal.internal.callback-url': 'https://attacker.example/', '__temporal.internal.links': '<x>; type="y"',
      });
      const task = await pollOperation(driver);
      assert.deepEqual(task.request.startOperation.links.map((link: RpcResponse) => ({ url: link.url, type: link.type })),
        [{ url: 'https://caller.example/run?a=1,2', type: 'example.Run' }]);
      assert.equal(task.request.header['nexus-link'], undefined);
      await driver.rpc('respondNexusTaskCompleted', {
        taskToken: task.taskToken, identity: 'handler', response: { startOperation: result },
      });
      const answered = await response;
      assert.equal(answered.statusCode, statusCode);
      assert.equal(answered.headers['nexus-link'], `<${handlerUrl}>; type="${workflowEventType}"`);
    }
    const { db } = driver.harness.store as unknown as { db: { prepare(sql: string): { get(): { count: number } } } };
    const callbacks = db.prepare(`SELECT COUNT(*) AS count FROM tasks WHERE task_kind = 'nexus-http-callback'`).get();
    assert.equal(callbacks.count, 0, 'a header cannot register a callback that the origin allow-list did not admit');
  });
});
