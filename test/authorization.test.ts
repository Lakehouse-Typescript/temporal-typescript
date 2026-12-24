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

test('namespace access permits SDK discovery and system roles remain cluster scoped', () => {
  const target = workflowTarget('GetSystemInfo', '');

  assert.equal(defaultAuthorize({ namespaceRoles: {} }, target), false);
  assert.equal(defaultAuthorize({ namespaceRoles: { orders: 'worker' } }, target), true);
  assert.equal(defaultAuthorize({ namespaceRoles: {}, systemRole: 'read' }, target), true);
  for (const systemRole of ['read', 'admin'] as const) {
    assert.equal(defaultAuthorize({ namespaceRoles: {}, systemRole }, workflowTarget('GetWorkflowExecutionHistory')), false);
    assert.equal(defaultAuthorize({ namespaceRoles: {}, systemRole }, workflowTarget('StartWorkflowExecution')), false);
  }
  const claims: AuthorizationClaims = { namespaceRoles: { orders: 'read' } };
  assert.equal(defaultAuthorize(claims, workflowTarget('GetSearchAttributes', 'orders')), true);
  assert.equal(defaultAuthorize(claims, workflowTarget('GetSearchAttributes', 'billing')), false);
  assert.equal(defaultAuthorize({ namespaceRoles: {}, systemRole: 'admin' }, workflowTarget('RegisterNamespace', '')), true);
});

test('ingress to a Nexus endpoint without a namespace needs the system worker role', () => {
  const target: AuthorizationTarget = {
    ...workflowTarget('pollNexusTaskQueue', ''), apiName: 'Nexus', request: { endpointId: 'e', service: 's', operation: 'o' },
  };
  assert.equal(defaultAuthorize({ namespaceRoles: {}, systemRole: 'worker' }, target), true);
  assert.equal(defaultAuthorize({ namespaceRoles: {}, systemRole: 'admin' }, target), true);
  assert.equal(defaultAuthorize({ namespaceRoles: {}, systemRole: 'read' }, target), false);
  assert.equal(defaultAuthorize({ namespaceRoles: { orders: 'admin', '': 'admin' } }, target), false);
  // An endpoint with a worker target still needs a role in that namespace.
  assert.equal(defaultAuthorize({ namespaceRoles: {}, systemRole: 'admin' }, { ...target, namespace: 'orders' }), false);
  assert.equal(defaultAuthorize({ namespaceRoles: { orders: 'worker' } }, { ...target, namespace: 'orders' }), true);
  // The same method called over gRPC without a namespace is not Nexus ingress.
  assert.equal(defaultAuthorize({ namespaceRoles: {}, systemRole: 'admin' }, workflowTarget('pollNexusTaskQueue', '')), false);
});
