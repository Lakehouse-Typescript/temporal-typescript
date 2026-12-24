import { createHash } from 'node:crypto';
import { resolve } from 'node:path';
import { pathToFileURL } from 'node:url';
import {
  Metadata,
  status,
  type ServerUnaryCall,
  type sendUnaryData,
  type UntypedServiceImplementation,
} from '@grpc/grpc-js';
import { createRemoteJWKSet, customFetch, jwtVerify, type JWTHeaderParameters, type JWTPayload } from 'jose';
import { asServiceError, RpcError } from './grpc.js';
import type { ActivityExecutionPrincipalRecord } from '../domain.js';
import { envInteger } from '../config/env.js';
import { authJwksMaxResponseBytes } from '../config/runtime-settings.js';
import { KeyedTokenBucketLimiter, peerHost } from './keyed-rate-limiter.js';
import { isLoopbackHost } from './network-address.js';
import { operatorServiceDefinition, workflowServiceDefinition } from './proto-service.js';

export type AuthorizationRole = 'read' | 'write' | 'worker' | 'admin';
export type AuthorizationAccess = 'read' | 'worker' | 'write' | 'admin';
const authorizationRoleLevel: Readonly<Record<AuthorizationRole, number>> = {
  read: 1,
  worker: 2,
  write: 3,
  admin: 4,
};
export const principalTypeMetadataKey = 'temporal-principal-type';
const forwardedPrincipalTypeMetadataKey = 'temporal-forwarded-principal-type-bin';
const forwardedPrincipalNameMetadataKey = 'temporal-forwarded-principal-name-at-write-time-bin';

const trustedPrincipalByMetadata = new WeakMap<Metadata, ActivityExecutionPrincipalRecord>();
const authenticatedClaimsByMetadata = new WeakMap<Metadata, AuthorizationClaims>();

export function principalFromMetadata(metadata?: Metadata): ActivityExecutionPrincipalRecord | undefined {
  return metadata ? trustedPrincipalByMetadata.get(metadata) : undefined;
}

/** Claims of the caller authenticated and authorized for this call, if an authorization provider ran. */
export function authenticatedClaimsFromMetadata(metadata?: Metadata): AuthorizationClaims | undefined {
  return metadata ? authenticatedClaimsByMetadata.get(metadata) : undefined;
}

/** Whether the authenticated caller holds the cluster-wide admin role that operator traffic requires. */
export function isOperatorPrincipal(claims: AuthorizationClaims | undefined): boolean {
  return claims?.systemRole === 'admin';
}

export function forwardedPrincipalFromMetadata(metadata?: Metadata): ActivityExecutionPrincipalRecord | undefined {
  if (!metadata) return undefined;
  const read = (key: string): string | undefined => {
    const value = metadata.get(key)[0];
    if (typeof value === 'string') return value;
    if (!Buffer.isBuffer(value)) return undefined;
    try {
      return new TextDecoder('utf-8', { fatal: true }).decode(value);
    } catch {
      return undefined;
    }
  };
  const type = read(forwardedPrincipalTypeMetadataKey);
  const nameAtWriteTime = read(forwardedPrincipalNameMetadataKey);
  return type && nameAtWriteTime ? { type, nameAtWriteTime } : undefined;
}

export function principalFromClaims(claims: AuthorizationClaims): ActivityExecutionPrincipalRecord | undefined {
  const type = typeof claims.principalType === 'string' && claims.principalType.length > 0
    ? claims.principalType
    : claims.authType;
  if (typeof type !== 'string' || type.length === 0 || typeof claims.subject !== 'string' || claims.subject.length === 0) {
    return undefined;
  }
  return { type, nameAtWriteTime: claims.subject };
}

export interface AuthorizationClaims {
  systemRole?: AuthorizationRole;
  namespaceRoles: Readonly<Record<string, AuthorizationRole>>;
  subject?: string;
  principalType?: string;
  authType?: string;
  attributes?: Readonly<Record<string, unknown>>;
}

export interface AuthorizationTarget {
  apiName: string;
  serviceName: string;
  methodName: string;
  namespace: string;
  request: Record<string, unknown>;
  clusterSearchAttributesAreClusterScoped?: boolean;
}

export interface AuthorizationContext {
  metadata: Metadata;
  target: AuthorizationTarget;
  deadline: Date | number;
  peer: string;
  signal?: AbortSignal;
}

export type AuthorizationDecision = boolean | { allow: boolean; reason?: string };

export interface AuthorizationProvider {
  authenticate(context: AuthorizationContext): Promise<AuthorizationClaims | null> | AuthorizationClaims | null;
  authorize(
    claims: AuthorizationClaims,
    target: AuthorizationTarget,
    context: AuthorizationContext,
  ): Promise<AuthorizationDecision> | AuthorizationDecision;
}

export class AuthorizationProviderRegistry {
  private readonly providers: AuthorizationProvider[] = [];

  register(provider: AuthorizationProvider): void {
    if (!provider || typeof provider.authenticate !== 'function' || typeof provider.authorize !== 'function') {
      throw new Error('Authorization providers must implement authenticate and authorize');
    }
    this.providers.push(provider);
  }

  get(): AuthorizationProvider | undefined {
    if (this.providers.length === 0) return undefined;
    if (this.providers.length === 1) return this.providers[0];
    const thisProviders = [...this.providers];
    const providerByClaims = new WeakMap<AuthorizationClaims, AuthorizationProvider>();
    return {
      async authenticate(context) {
        for (const provider of thisProviders) {
          let claims: AuthorizationClaims | null;
          try {
            claims = await provider.authenticate(context);
          } catch (error) {
            if (error instanceof RpcError && error.code === status.UNAUTHENTICATED) continue;
            throw error;
          }
          if (!claims) continue;
          const selected: AuthorizationClaims = {
            ...claims,
            namespaceRoles: Object.assign(Object.create(null), claims.namespaceRoles),
          };
          providerByClaims.set(selected, provider);
          return selected;
        }
        return null;
      },
      authorize(claims, target, context) {
        const provider = providerByClaims.get(claims);
        return provider ? provider.authorize(claims, target, context) : false;
      },
    };
  }
}

const workflowClusterReadMethods = new Set([
  'getClusterInfo',
  'getSearchAttributes',
  'getSystemInfo',
  'listNamespaces',
]);

const workflowNamespaceAdminMethods = new Set([
  'registerNamespace',
  'updateNamespace',
  'deprecateNamespace',
]);

const workflowNamespaceReadMethods = new Set([
  'describeNamespace',
  'getWorkflowExecutionHistory',
  'getWorkflowExecutionHistoryReverse',
  'countActivityExecutions',
  'countNexusOperationExecutions',
  'describeActivityExecution',
  'describeNexusOperationExecution',
  'pollActivityExecution',
  'pollNexusOperationExecution',
  'listActivityExecutions',
  'listNexusOperationExecutions',
  'listOpenWorkflowExecutions',
  'listClosedWorkflowExecutions',
  'listWorkflowExecutions',
  'listArchivedWorkflowExecutions',
  'scanWorkflowExecutions',
  'countWorkflowExecutions',
  'queryWorkflow',
  'describeWorkflowExecution',
  'describeTaskQueue',
  'listTaskQueuePartitions',
  'describeSchedule',
  'listScheduleMatchingTimes',
  'listSchedules',
  'countSchedules',
  'getWorkerBuildIdCompatibility',
  'getWorkerVersioningRules',
  'getWorkerTaskReachability',
  'pollWorkflowExecutionUpdate',
  'describeBatchOperation',
  'listBatchOperations',
  'describeDeployment',
  'listDeployments',
  'getDeploymentReachability',
  'getCurrentDeployment',
  'describeWorkerDeploymentVersion',
  'describeWorkerDeployment',
  'listWorkerDeployments',
  'describeWorkflowRule',
  'listWorkflowRules',
  'listWorkers',
  'countWorkers',
  'describeWorker',
  'fetchWorkerConfig',
  'pollWorkflowExecutionTimeSkipping',
]);

const workflowNamespaceWorkerMethods = new Set([
  'pollWorkflowTaskQueue',
  'respondWorkflowTaskCompleted',
  'respondWorkflowTaskFailed',
  'pollActivityTaskQueue',
  'recordActivityTaskHeartbeat',
  'recordActivityTaskHeartbeatById',
  'respondActivityTaskCompleted',
  'respondActivityTaskCompletedById',
  'respondActivityTaskFailed',
  'respondActivityTaskFailedById',
  'respondActivityTaskCanceled',
  'respondActivityTaskCanceledById',
  'respondQueryTaskCompleted',
  'resetStickyTaskQueue',
  'shutdownWorker',
  'pollNexusTaskQueue',
  'respondNexusTaskCompleted',
  'respondNexusTaskFailed',
  'recordWorkerHeartbeat',
  'updateWorkerBuildIdCompatibility',
]);

const workflowNamespaceWriteMethods = new Set([
  'executeMultiOperation',
  'startWorkflowExecution',
  'pollWorkflowTaskQueue',
  'respondWorkflowTaskCompleted',
  'respondWorkflowTaskFailed',
  'pollActivityTaskQueue',
  'recordActivityTaskHeartbeat',
  'recordActivityTaskHeartbeatById',
  'respondActivityTaskCompleted',
  'respondActivityTaskCompletedById',
  'respondActivityTaskFailed',
  'respondActivityTaskFailedById',
  'respondActivityTaskCanceled',
  'respondActivityTaskCanceledById',
  'respondQueryTaskCompleted',
  'resetStickyTaskQueue',
  'shutdownWorker',
  'requestCancelWorkflowExecution',
  'signalWorkflowExecution',
  'signalWithStartWorkflowExecution',
  'resetWorkflowExecution',
  'terminateWorkflowExecution',
  'deleteWorkflowExecution',
  'pollNexusTaskQueue',
  'respondNexusTaskCompleted',
  'respondNexusTaskFailed',
  'deleteActivityExecution',
  'deleteNexusOperationExecution',
  'requestCancelActivityExecution',
  'requestCancelNexusOperationExecution',
  'startActivityExecution',
  'startNexusOperationExecution',
  'terminateActivityExecution',
  'terminateNexusOperationExecution',
  'createSchedule',
  'updateSchedule',
  'patchSchedule',
  'deleteSchedule',
  'updateWorkerBuildIdCompatibility',
  'updateWorkerVersioningRules',
  'setCurrentDeployment',
  'updateWorkflowExecution',
  'startBatchOperation',
  'stopBatchOperation',
  'updateActivityOptions',
  'pauseActivity',
  'unpauseActivity',
  'resetActivity',
  'pauseActivityExecution',
  'updateActivityExecutionOptions',
  'unpauseActivityExecution',
  'resetActivityExecution',
  'updateWorkflowExecutionOptions',
  'setWorkerDeploymentCurrentVersion',
  'setWorkerDeploymentRampingVersion',
  'setWorkerDeploymentManager',
  'createWorkerDeployment',
  'deleteWorkerDeployment',
  'createWorkerDeploymentVersion',
  'updateWorkerDeploymentVersionComputeConfig',
  'validateWorkerDeploymentVersionComputeConfig',
  'deleteWorkerDeploymentVersion',
  'updateWorkerDeploymentVersionMetadata',
  'createWorkflowRule',
  'deleteWorkflowRule',
  'triggerWorkflowRule',
  'recordWorkerHeartbeat',
  'updateTaskQueueConfig',
  'updateWorkerConfig',
  'pauseWorkflowExecution',
  'unpauseWorkflowExecution',
]);

const operatorNamespaceReadMethods = new Set([
  'listSearchAttributes',
  'describeNamespaceRestore',
]);

const operatorNamespaceAdminMethods = new Set([
  'addSearchAttributes',
  'removeSearchAttributes',
  'deleteNamespace',
  'softDeleteNamespace',
  'restoreNamespace',
]);

const operatorClusterAdminMethods = new Set([
  'addOrUpdateRemoteCluster',
  'removeRemoteCluster',
  'listClusters',
  'createNexusEndpoint',
  'updateNexusEndpoint',
  'deleteNexusEndpoint',
  'getNexusEndpoint',
  'listNexusEndpoints',
]);

function assertAuthorizationMethodCoverage(
  serviceName: string,
  methods: readonly string[],
  classifications: readonly { name: string; methods: ReadonlySet<string> }[],
  allowedOverlaps: readonly (readonly string[])[] = [],
): void {
  const methodSet = new Set(methods);
  const classificationsByMethod = new Map<string, string[]>();
  for (const classification of classifications) {
    for (const method of classification.methods) {
      const names = classificationsByMethod.get(method) ?? [];
      names.push(classification.name);
      classificationsByMethod.set(method, names);
    }
  }
  const classifiedMethods = new Set(classificationsByMethod.keys());
  const unclassified = methods.filter(method => !classifiedMethods.has(method));
  const obsolete = [...classifiedMethods].filter(method => !methodSet.has(method));
  const unexpectedOverlaps = [...classificationsByMethod]
    .filter(([, names]) => names.length > 1 &&
      !allowedOverlaps.some(allowed => allowed.length === names.length && allowed.every(name => names.includes(name))))
    .map(([method, names]) => `${method} (${names.join(', ')})`);
  if (unclassified.length > 0 || obsolete.length > 0 || unexpectedOverlaps.length > 0) {
    const details = [
      ...(unclassified.length > 0 ? [`unclassified: ${unclassified.join(', ')}`] : []),
      ...(obsolete.length > 0 ? [`unknown role entries: ${obsolete.join(', ')}`] : []),
      ...(unexpectedOverlaps.length > 0 ? [`overlapping roles: ${unexpectedOverlaps.join(', ')}`] : []),
    ];
    throw new Error(`Built-in JWT authorization for ${serviceName} does not match its RPC methods (${details.join('; ')})`);
  }
}

function assertBuiltInJwtAuthorizationCoverage(): void {
  assertAuthorizationMethodCoverage('WorkflowService', Object.keys(workflowServiceDefinition), [
    { name: 'cluster-read', methods: workflowClusterReadMethods },
    { name: 'namespace-admin', methods: workflowNamespaceAdminMethods },
    { name: 'namespace-read', methods: workflowNamespaceReadMethods },
    { name: 'namespace-worker', methods: workflowNamespaceWorkerMethods },
    { name: 'namespace-write', methods: workflowNamespaceWriteMethods },
  ], [['namespace-worker', 'namespace-write']]);
  assertAuthorizationMethodCoverage('OperatorService', Object.keys(operatorServiceDefinition), [
    { name: 'namespace-read', methods: operatorNamespaceReadMethods },
    { name: 'namespace-admin', methods: operatorNamespaceAdminMethods },
    { name: 'cluster-admin', methods: operatorClusterAdminMethods },
  ]);
}

function isRoleAllowed(role: AuthorizationRole | undefined, required: AuthorizationAccess): boolean {
  if (!role) return false;
  return authorizationRoleLevel[role] >= authorizationRoleLevel[required];
}

function strongestRole(
  current: AuthorizationRole | undefined,
  granted: AuthorizationRole,
): AuthorizationRole {
  return current && authorizationRoleLevel[current] > authorizationRoleLevel[granted] ? current : granted;
}

function requestNamespace(request: Record<string, unknown>): string {
  const namespaceValue = request.namespace;
  if (typeof namespaceValue === 'string') return namespaceValue;
  if (namespaceValue && typeof namespaceValue === 'object' && !Array.isArray(namespaceValue)) {
    const namespaceObject = namespaceValue as Record<string, unknown>;
    if (typeof namespaceObject.name === 'string') return namespaceObject.name;
    if (typeof namespaceObject.namespace === 'string') return namespaceObject.namespace;
  }
  const nested = request.request;
  if (nested && typeof nested === 'object' && !Array.isArray(nested)) {
    return requestNamespace(nested as Record<string, unknown>);
  }
  return '';
}

export function defaultAuthorize(claims: AuthorizationClaims, target: AuthorizationTarget): AuthorizationDecision {
  const methodName = target.methodName[0]?.toLowerCase() + target.methodName.slice(1);
  const isWorkflowService = target.serviceName.endsWith('.WorkflowService');
  const isNexusService = target.serviceName.endsWith('.NexusService');
  const isOperatorService = target.serviceName.endsWith('.OperatorService');
  const isTestService = target.serviceName.endsWith('.TestService');

  if (isTestService) return claims.systemRole === 'admin';

  const authorizeNamespace = (required: AuthorizationAccess): boolean =>
    Boolean(target.namespace && isRoleAllowed(claims.namespaceRoles[target.namespace], required));

  // HTTP ingress to a Nexus endpoint with an external target, which belongs to no namespace.
  if (target.apiName === 'Nexus' && !target.namespace) return isRoleAllowed(claims.systemRole, 'worker');

  if (isWorkflowService) {
    if (methodName === 'getSystemInfo' && Object.keys(claims.namespaceRoles).length > 0) return true;
    if (methodName === 'getSearchAttributes' && target.namespace) return authorizeNamespace('read');
    if (workflowClusterReadMethods.has(methodName)) return isRoleAllowed(claims.systemRole, 'read');
    if (methodName === 'registerNamespace') return isRoleAllowed(claims.systemRole, 'admin');
    if (workflowNamespaceAdminMethods.has(methodName)) return authorizeNamespace('admin');
    if (workflowNamespaceWorkerMethods.has(methodName)) return authorizeNamespace('worker');
    if (workflowNamespaceWriteMethods.has(methodName)) return authorizeNamespace('write');
    if (workflowNamespaceReadMethods.has(methodName)) return authorizeNamespace('read');
    return false;
  }

  if (isNexusService) {
    if (methodName === 'dispatchByNamespaceAndTaskQueue') return authorizeNamespace('write');
    return false;
  }

  if (isOperatorService) {
    if (target.clusterSearchAttributesAreClusterScoped &&
      (methodName === 'addSearchAttributes' || methodName === 'removeSearchAttributes')) {
      return isRoleAllowed(claims.systemRole, 'admin');
    }
    if (operatorClusterAdminMethods.has(methodName)) return isRoleAllowed(claims.systemRole, 'admin');
    if (operatorNamespaceAdminMethods.has(methodName)) return authorizeNamespace('admin');
    if (operatorNamespaceReadMethods.has(methodName)) return authorizeNamespace('read');
    return false;
  }

  return false;
}

function invalidToken(): RpcError {
  return new RpcError(status.UNAUTHENTICATED, 'Request authentication failed');
}

function requiredEnvironment(name: string): string {
  const value = process.env[name]?.trim();
  if (!value) throw new Error(`${name} is required when TEMPORAL_AUTH_JWKS_URL is configured`);
  return value;
}

function parsePositiveInteger(value: string | undefined, setting: string, fallback: number): number {
  if (value === undefined || value.trim() === '') return fallback;
  const parsed = Number(value);
  if (!Number.isSafeInteger(parsed) || parsed < 1) throw new Error(`${setting} must be a positive integer`);
  return parsed;
}

function parseNonNegativeInteger(value: string | undefined, setting: string, fallback: number): number {
  if (value === undefined || value.trim() === '') return fallback;
  const parsed = Number(value);
  if (!Number.isSafeInteger(parsed) || parsed < 0) throw new Error(`${setting} must be a non-negative integer`);
  return parsed;
}

function parseBearerToken(context: AuthorizationContext): string {
  const authorizationValues = context.metadata.get('authorization');
  if (authorizationValues.length !== 1 || typeof authorizationValues[0] !== 'string') throw invalidToken();
  const match = /^Bearer ([A-Za-z0-9._~-]+)$/i.exec(authorizationValues[0]);
  const token = match?.[1];
  if (!token || token.length > 16 * 1024) throw invalidToken();
  return token;
}

function roleFromPermission(permission: string): { namespace: string; role: AuthorizationRole } | undefined {
  const match = /^(.+):(read|write|worker|admin)$/i.exec(permission);
  if (!match?.[1] || match[0].length !== permission.length) return undefined;
  return { namespace: match[1], role: match[2]!.toLowerCase() as AuthorizationRole };
}

function validateTokenClaims(payload: JWTPayload, maxLifetimeSeconds: number, clockToleranceSeconds: number): void {
  const now = Math.floor(Date.now() / 1000);
  if (typeof payload.exp !== 'number' || !Number.isFinite(payload.exp) ||
      payload.exp <= now - clockToleranceSeconds || payload.exp > now + maxLifetimeSeconds) {
    throw invalidToken();
  }
  if (payload.iat !== undefined && (typeof payload.iat !== 'number' || !Number.isFinite(payload.iat) ||
      payload.iat > now + clockToleranceSeconds || payload.exp - payload.iat > maxLifetimeSeconds)) {
    throw invalidToken();
  }
}

/** True for `localhost` and valid loopback IP literals (WHATWG URL hostnames keep IPv6 brackets). */
export function isLoopbackUrlHostname(hostname: string): boolean {
  return isLoopbackHost(hostname);
}

class JwksResponseTooLargeError extends Error {
  constructor(maxBytes: number) {
    super(`JWKS HTTP response exceeds ${maxBytes} byte limit`);
    this.name = 'JwksResponseTooLargeError';
  }
}

async function fetchJwksResponse(
  url: string,
  options: { headers: Headers; method: 'GET'; redirect: 'manual'; signal: AbortSignal },
  maxBytes: number,
): Promise<Response> {
  const response = await fetch(url, options);
  if (response.status !== 200 || !response.body) {
    if (response.status !== 200) await response.body?.cancel().catch(() => undefined);
    return response;
  }

  const reader = response.body.getReader();
  const chunks: Uint8Array[] = [];
  let size = 0;
  try {
    for (;;) {
      const { done, value } = await reader.read();
      if (done) break;
      size += value.byteLength;
      if (size > maxBytes) {
        await reader.cancel().catch(() => undefined);
        throw new JwksResponseTooLargeError(maxBytes);
      }
      chunks.push(value);
    }
  } finally {
    reader.releaseLock();
  }

  const body = new Uint8Array(size);
  let offset = 0;
  for (const chunk of chunks) {
    body.set(chunk, offset);
    offset += chunk.byteLength;
  }
  return new Response(body, { status: response.status, statusText: response.statusText });
}

/**
 * JWKS fetch failures are the key server's problem, not the caller's: timeouts, network errors, non-200
 * responses, oversized bodies, and malformed key sets all map to UNAVAILABLE so clients retry.
 */
export function isJwksUnavailableError(error: unknown): boolean {
  if (!(error instanceof Error)) return false;
  if (error instanceof JwksResponseTooLargeError) return true;
  if (['JWKSTimeout', 'AbortError', 'TimeoutError', 'TypeError'].includes(error.name)) return true;
  const code = (error as { code?: unknown }).code;
  // jose raises its generic JOSEError only for JWKS HTTP failures (non-200 status or unparsable JSON).
  return (error.name === 'JOSEError' && code === 'ERR_JOSE_GENERIC') || code === 'ERR_JWKS_INVALID';
}

/** An absent `typ` is accepted; when present it must be `JWT` or `at+jwt` (RFC 9068), optionally `application/`-prefixed. */
export function acceptedTokenType(typ: unknown): boolean {
  if (typ === undefined) return true;
  if (typeof typ !== 'string') return false;
  const normalized = typ.trim().toLowerCase().replace(/^application\//, '');
  return normalized === 'jwt' || normalized === 'at+jwt';
}

function createJwtAuthorizationProvider(): AuthorizationProvider {
  assertBuiltInJwtAuthorizationCoverage();
  const jwksValue = requiredEnvironment('TEMPORAL_AUTH_JWKS_URL');
  const jwksUrl = new URL(jwksValue);
  if (jwksUrl.username || jwksUrl.password || jwksUrl.hash) {
    throw new Error('TEMPORAL_AUTH_JWKS_URL must not contain credentials or a fragment');
  }
  if (jwksUrl.protocol !== 'https:' && jwksUrl.protocol !== 'http:') {
    throw new Error('TEMPORAL_AUTH_JWKS_URL must use HTTPS');
  }
  if (jwksUrl.protocol === 'http:' && !isLoopbackUrlHostname(jwksUrl.hostname)) {
    throw new Error('TEMPORAL_AUTH_JWKS_URL must use HTTPS outside loopback');
  }
  const issuer = requiredEnvironment('TEMPORAL_AUTH_ISSUER');
  const audiences = requiredEnvironment('TEMPORAL_AUTH_AUDIENCE').split(',').map(value => value.trim()).filter(Boolean);
  if (audiences.length === 0) throw new Error('TEMPORAL_AUTH_AUDIENCE must contain at least one audience');
  const permissionClaim = process.env.TEMPORAL_AUTH_PERMISSIONS_CLAIM?.trim() || 'permissions';
  const maxLifetimeSeconds = parsePositiveInteger(
    process.env.TEMPORAL_AUTH_MAX_TOKEN_LIFETIME_SECONDS,
    'TEMPORAL_AUTH_MAX_TOKEN_LIFETIME_SECONDS',
    60 * 60,
  );
  const clockToleranceSeconds = parseNonNegativeInteger(
    process.env.TEMPORAL_AUTH_CLOCK_TOLERANCE_SECONDS,
    'TEMPORAL_AUTH_CLOCK_TOLERANCE_SECONDS',
    30,
  );
  const maxJwksResponseBytes = authJwksMaxResponseBytes();
  const remoteJwks = createRemoteJWKSet(jwksUrl, {
    timeoutDuration: parsePositiveInteger(process.env.TEMPORAL_AUTH_JWKS_TIMEOUT_MS, 'TEMPORAL_AUTH_JWKS_TIMEOUT_MS', 5_000),
    cacheMaxAge: parsePositiveInteger(process.env.TEMPORAL_AUTH_JWKS_CACHE_MS, 'TEMPORAL_AUTH_JWKS_CACHE_MS', 10 * 60_000),
    cooldownDuration: 30_000,
    [customFetch]: (url, options) => fetchJwksResponse(url, options, maxJwksResponseBytes),
  });

  return {
    async authenticate(context) {
      const token = parseBearerToken(context);
      let payload: JWTPayload;
      let protectedHeader: JWTHeaderParameters;
      try {
        ({ payload, protectedHeader } = await jwtVerify(token, remoteJwks, {
          issuer,
          audience: audiences,
          algorithms: ['RS256', 'RS384', 'RS512', 'PS256', 'PS384', 'PS512', 'ES256', 'ES384', 'ES512', 'EdDSA'],
          clockTolerance: clockToleranceSeconds,
        }));
      } catch (error) {
        if (isJwksUnavailableError(error)) {
          throw new RpcError(status.UNAVAILABLE, 'Authentication keys are temporarily unavailable');
        }
        throw invalidToken();
      }
      if (!acceptedTokenType(protectedHeader.typ)) throw invalidToken();
      validateTokenClaims(payload, maxLifetimeSeconds, clockToleranceSeconds);
      const rawPermissions = payload[permissionClaim];
      if (!Array.isArray(rawPermissions) || rawPermissions.some(value => typeof value !== 'string')) throw invalidToken();
      const namespaceRoles = Object.create(null) as Record<string, AuthorizationRole>;
      let systemRole: AuthorizationRole | undefined;
      for (const permission of rawPermissions as string[]) {
        const parsed = roleFromPermission(permission);
        if (!parsed) throw invalidToken();
        if (parsed.namespace === 'temporal-system') systemRole = strongestRole(systemRole, parsed.role);
        else namespaceRoles[parsed.namespace] = strongestRole(namespaceRoles[parsed.namespace], parsed.role);
      }
      const claims: AuthorizationClaims = { namespaceRoles, authType: 'jwt' };
      if (systemRole) claims.systemRole = systemRole;
      if (typeof payload.sub === 'string') claims.subject = payload.sub;
      return claims;
    },
    authorize: defaultAuthorize,
  };
}

export async function authorizationProviderFromEnvironment(): Promise<AuthorizationProvider | undefined> {
  const modulePaths = (process.env.TEMPORAL_AUTH_MODULES ?? '').split(',').map(path => path.trim()).filter(Boolean);
  const jwksUrl = process.env.TEMPORAL_AUTH_JWKS_URL?.trim();
  const registry = new AuthorizationProviderRegistry();
  if (jwksUrl) registry.register(createJwtAuthorizationProvider());
  for (const modulePath of modulePaths) {
    const loaded = await import(pathToFileURL(resolve(modulePath)).href) as {
      registerAuthorization?: (target: AuthorizationProviderRegistry) => unknown;
    };
    if (typeof loaded.registerAuthorization !== 'function') {
      throw new Error(`Authorization module ${modulePath} must export registerAuthorization(registry)`);
    }
    await loaded.registerAuthorization(registry);
  }
  const provider = registry.get();
  if (!provider && modulePaths.length > 0) throw new Error('TEMPORAL_AUTH_MODULES did not register an authorization provider');
  return provider;
}

export function authorizationConfigured(provider: AuthorizationProvider | undefined): boolean {
  return provider !== undefined;
}

/** Records failed authentications under a bounded caller key and blocks a key that keeps failing. */
export interface FailedAuthenticationLimiter {
  isExhausted(key: string): boolean;
  record(key: string): void;
}

export function failedAuthenticationLimiterFromEnvironment(): FailedAuthenticationLimiter | undefined {
  const failuresPerMinute = envInteger('TEMPORAL_AUTH_MAX_FAILURES_PER_MINUTE', 60, { min: 0, max: 1_000_000 });
  if (failuresPerMinute === 0) return undefined;
  return new KeyedTokenBucketLimiter({
    ratePerSecond: failuresPerMinute / 60,
    burst: failuresPerMinute,
    maxKeys: 10_000,
  });
}

let sharedFailedAuthenticationLimiter: FailedAuthenticationLimiter | undefined;
let sharedFailedAuthenticationLimiterLoaded = false;

export function defaultFailedAuthenticationLimiter(): FailedAuthenticationLimiter | undefined {
  if (!sharedFailedAuthenticationLimiterLoaded) {
    sharedFailedAuthenticationLimiter = failedAuthenticationLimiterFromEnvironment();
    sharedFailedAuthenticationLimiterLoaded = true;
  }
  return sharedFailedAuthenticationLimiter;
}

/** Keeps invalid credentials behind the same proxy from sharing one failure bucket. */
export function authenticationFailureRateLimitKey(
  context: AuthorizationContext,
  fallbackPeerKey = peerHost(context.peer),
): string {
  const credentialHeaders = ['authorization', 'x-api-key', 'api-key', 'x-auth-token', 'x-access-token'];
  const credentials = credentialHeaders.flatMap(name =>
    context.metadata.get(name).map(value => [name, value] as const));
  if (credentials.length === 0) return `peer:${fallbackPeerKey}`;
  const digest = createHash('sha256');
  for (const [name, value] of credentials) {
    digest.update(name);
    digest.update('\0');
    digest.update(value);
    digest.update('\0');
  }
  return `credential:${digest.digest('hex')}`;
}

function tooManyAuthenticationFailures(): RpcError {
  return new RpcError(status.RESOURCE_EXHAUSTED, 'Too many failed authentication attempts; retry later');
}

/**
 * Authenticates a request, rejecting callers that exceeded the failed-authentication budget before the provider
 * runs (so failing callers cannot hammer the provider or its key server) and charging each failure to the key.
 */
export async function authenticateRequest(
  provider: AuthorizationProvider,
  context: AuthorizationContext,
  limiter: FailedAuthenticationLimiter | undefined = defaultFailedAuthenticationLimiter(),
  limiterKey: string = peerHost(context.peer),
): Promise<AuthorizationClaims> {
  if (limiter?.isExhausted(limiterKey)) throw tooManyAuthenticationFailures();
  let claims: AuthorizationClaims | null;
  try {
    claims = await provider.authenticate(context);
  } catch (error) {
    if (error instanceof RpcError) {
      if (error.code === status.UNAUTHENTICATED) limiter?.record(limiterKey);
      throw error;
    }
    throw new RpcError(status.UNAVAILABLE, 'Authentication provider failed');
  }
  if (!claims) {
    limiter?.record(limiterKey);
    throw invalidToken();
  }
  return claims;
}

export interface AuthorizeServiceHandlersOptions {
  /** Defaults to the process-wide limiter from TEMPORAL_AUTH_MAX_FAILURES_PER_MINUTE; `null` disables it. */
  failedAuthenticationLimiter?: FailedAuthenticationLimiter | null;
  /** Finds the namespace to authorize when a request gives `namespaceId` instead of a name. */
  namespaceNameById?: ((namespaceId: string) => Promise<string | undefined>) | undefined;
}

export function authorizeServiceHandlers(
  serviceDefinition: Record<string, unknown>,
  serviceName: string,
  handlers: UntypedServiceImplementation,
  provider: AuthorizationProvider | undefined,
  clusterSearchAttributesAreClusterScoped = false,
  options: AuthorizeServiceHandlersOptions = {},
): UntypedServiceImplementation {
  if (!provider) return handlers;
  const failedAuthenticationLimiter = options.failedAuthenticationLimiter === undefined
    ? defaultFailedAuthenticationLimiter()
    : options.failedAuthenticationLimiter ?? undefined;
  const protectedHandlers: UntypedServiceImplementation = {};
  for (const [methodName, implementation] of Object.entries(handlers)) {
    const unaryImplementation = implementation as unknown as (
      call: ServerUnaryCall<Record<string, unknown>, unknown>,
      callback: sendUnaryData<unknown>,
    ) => void;
    const definition = serviceDefinition[methodName] as { path?: unknown } | undefined;
    const apiName = typeof definition?.path === 'string'
      ? definition.path
      : `/${serviceName}/${methodName}`;
    protectedHandlers[methodName] = (
      call: ServerUnaryCall<Record<string, unknown>, unknown>,
      callback: sendUnaryData<unknown>,
    ): void => {
      const target: AuthorizationTarget = {
        apiName,
        serviceName,
        methodName,
        namespace: requestNamespace(call.request),
        request: call.request,
        ...(clusterSearchAttributesAreClusterScoped ? { clusterSearchAttributesAreClusterScoped: true } : {}),
      };
      const context: AuthorizationContext = {
        metadata: call.metadata,
        target,
        deadline: call.getDeadline(),
        peer: call.getPeer(),
      };
      void Promise.resolve().then(async () => {
        if (call.cancelled) throw new RpcError(status.CANCELLED, 'Request was cancelled');
        const claims = await authenticateRequest(
          provider, context, failedAuthenticationLimiter, authenticationFailureRateLimitKey(context),
        );
        const { namespaceId } = call.request;
        if (options.namespaceNameById && !target.namespace && typeof namespaceId === 'string' && namespaceId.trim()) {
          target.namespace = await options.namespaceNameById(namespaceId.trim()) ?? '';
        }
        if (call.cancelled) throw new RpcError(status.CANCELLED, 'Request was cancelled');
        let decision: AuthorizationDecision;
        try {
          decision = await provider.authorize(claims, target, context);
        } catch (error) {
          if (error instanceof RpcError) throw error;
          throw new RpcError(status.UNAVAILABLE, 'Authorization provider failed');
        }
        const allowed = typeof decision === 'boolean' ? decision : decision.allow;
        if (!allowed) throw new RpcError(status.PERMISSION_DENIED, 'Request unauthorized');
        authenticatedClaimsByMetadata.set(call.metadata, claims);
        const principal = principalFromClaims(claims);
        if (principal) {
          trustedPrincipalByMetadata.set(call.metadata, principal);
          call.metadata.set(forwardedPrincipalTypeMetadataKey, Buffer.from(principal.type, 'utf8'));
          call.metadata.set(forwardedPrincipalNameMetadataKey, Buffer.from(principal.nameAtWriteTime, 'utf8'));
        } else {
          trustedPrincipalByMetadata.delete(call.metadata);
          call.metadata.remove(forwardedPrincipalTypeMetadataKey);
          call.metadata.remove(forwardedPrincipalNameMetadataKey);
        }
        if (methodName === 'recordWorkerHeartbeat') {
          call.metadata.set(principalTypeMetadataKey,
            typeof claims.principalType === 'string' ? claims.principalType : 'user');
        }
      }).then(
        () => {
          try {
            unaryImplementation(call, callback);
          } catch (error) {
            callback(asServiceError(error, target.apiName));
          }
        },
        error => callback(asServiceError(error, target.apiName)),
      );
    };
  }
  return protectedHandlers;
}
