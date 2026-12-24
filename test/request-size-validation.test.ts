/**
 * Length limits on public requests: TEMPORAL_MAX_ID_LENGTH covers identifiers, not failure messages, and
 * TEMPORAL_MAX_PAYLOAD_BYTES covers payloads that arrive over gRPC once it is set. Both settings are read when the
 * transport modules load, so each case runs those modules in a process of its own.
 */
import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import { test } from 'node:test';

const projectRoot = fileURLToPath(new URL('..', import.meta.url));

/** Sends each request through the frontend's request checks, as decoded gRPC messages, and returns what each answers. */
function answers(requests: string, environment: Record<string, string> = {}): string[] {
  const script = `
    import { Metadata, status } from '@grpc/grpc-js';
    import { temporal } from './src/temporal-proto.js';
    import { unary } from './src/transport/grpc.js';
    import { FrontendRateLimiter } from './src/transport/frontend-rate-limiter.js';
    import { WorkflowTaskCompletionPaginationConfigProvider } from './src/history/workflow-task-completion-pagination.js';
    const api = temporal.api.workflowservice.v1;
    const { handle } = new FrontendRateLimiter(new WorkflowTaskCompletionPaginationConfigProvider())
      .wrapHandlers({ handle: unary(() => ({})) });
    const send = (type, message) => new Promise(resolve => handle({
      request: type.decode(type.encode(message).finish()), metadata: new Metadata(), cancelled: false,
      getPath: () => '/test/Handle', getDeadline: () => Date.now() + 5000, getPeer: () => '127.0.0.1:1',
    }, error => resolve(error ? status[error.code] + ': ' + error.details : 'accepted')));
    const input = bytes => ({ payloads: [{ metadata: { encoding: Buffer.from('json/plain') }, data: Buffer.alloc(bytes, 0x31) }] });
    const answers = [];
    for (const [type, message] of ${requests}) answers.push(await send(type, message));
    console.log(JSON.stringify(answers));
    process.exit(0);`;
  const result = spawnSync(process.execPath, ['--import', 'tsx', '--input-type=module', '--eval', script], {
    cwd: projectRoot,
    env: { PATH: process.env.PATH ?? '', HOME: process.env.HOME ?? '', ...environment },
    encoding: 'utf8',
    timeout: 120_000,
  });
  assert.equal(result.status, 0, result.stderr);
  return JSON.parse(result.stdout.trim().split('\n').at(-1)!) as string[];
}

test('failure messages are not identifiers', () => {
  const [workflow, activity, nested, identifier] = answers(`[
    [api.RespondWorkflowTaskCompletedRequest, { commands: [{
      failWorkflowExecutionCommandAttributes: { failure: { message: 'm'.repeat(5000) } },
    }] }],
    [api.RespondActivityTaskFailedRequest, { failure: { message: 'm'.repeat(5000), stackTrace: 's'.repeat(5000) } }],
    [api.RespondActivityTaskFailedRequest, { failure: { message: 'm', cause: { message: 'c'.repeat(5000) } } }],
    [api.StartWorkflowExecutionRequest, { workflowId: 'w'.repeat(1001) }],
  ]`);
  assert.deepEqual([workflow, activity, nested], ['accepted', 'accepted', 'accepted']);
  assert.match(identifier!, /^INVALID_ARGUMENT: request\.workflowId exceeds the maximum identifier length of 1000/);
});

test('TEMPORAL_MAX_PAYLOAD_BYTES limits payloads sent over gRPC', () => {
  const [small, large, inFailure] = answers(`[
    [api.StartWorkflowExecutionRequest, { workflowId: 'w', input: input(500) }],
    [api.StartWorkflowExecutionRequest, { workflowId: 'w', input: input(501) }],
    [api.RespondActivityTaskFailedRequest, { failure: { applicationFailureInfo: { details: input(501) } } }],
  ]`, { TEMPORAL_MAX_PAYLOAD_BYTES: '500' });
  assert.equal(small, 'accepted');
  for (const answer of [large, inFailure]) {
    assert.equal(answer, 'RESOURCE_EXHAUSTED: Temporal Payload.data exceeds TEMPORAL_MAX_PAYLOAD_BYTES (500 bytes)');
  }
});

test('without TEMPORAL_MAX_PAYLOAD_BYTES a large gRPC payload is left to the blob size limit of the RPC', () => {
  // History fails the activity or workflow task for it, as Temporal does; a RESOURCE_EXHAUSTED here would be retried.
  assert.deepEqual(answers('[[api.RespondActivityTaskCompletedRequest, { result: input(3 * 1024 * 1024) }]]'), ['accepted']);
});
