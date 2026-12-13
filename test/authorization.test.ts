import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  defaultAuthorize,
  type AuthorizationClaims,
  type AuthorizationTarget,
} from '../src/transport/authorization.js';

function workflowTarget(methodName: string, namespace = 'orders'): AuthorizationTarget {
  return {
    apiName: `temporal.api.workflowservice.v1.WorkflowService/${methodName}`,
    serviceName: 'temporal.api.workflowservice.v1.WorkflowService',
    methodName,
    namespace,
    request: { namespace },
  };
}

test('worker role can complete tasks but cannot terminate workflows', () => {
  const claims: AuthorizationClaims = { namespaceRoles: { orders: 'worker' } };

  assert.equal(defaultAuthorize(claims, workflowTarget('PollWorkflowTaskQueue')), true);
  assert.equal(defaultAuthorize(claims, workflowTarget('RespondWorkflowTaskCompleted')), true);
  assert.equal(defaultAuthorize(claims, workflowTarget('TerminateWorkflowExecution')), false);
});

test('namespace roles do not authorize requests in another namespace', () => {
  const claims: AuthorizationClaims = { namespaceRoles: { orders: 'worker' } };

  assert.equal(defaultAuthorize(claims, workflowTarget('PollWorkflowTaskQueue', 'billing')), false);
});

test('namespace-less system information requires a system read role', () => {
  const target = workflowTarget('GetSystemInfo', '');

  assert.equal(defaultAuthorize({ namespaceRoles: { orders: 'admin' } }, target), false);
  assert.equal(defaultAuthorize({ namespaceRoles: {}, systemRole: 'read' }, target), true);
});
