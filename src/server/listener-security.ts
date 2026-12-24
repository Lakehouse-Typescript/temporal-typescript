/**
 * Listener security that depends on more than the environment: the authorization provider (which may load
 * modules), the bind-address rules that need it, the HTTP TLS key pair, and the per-route HTTP peer policies.
 */
import {
  authorizationConfigured,
  authorizationProviderFromEnvironment,
  type AuthorizationProvider,
} from '../transport/authorization.js';
import {
  defaultTrustLoopback,
  type HttpPeerPolicy,
  validateTrustedProxyCidrs,
} from '../transport/http-gateway.js';
import { KeyedTokenBucketLimiter } from '../transport/keyed-rate-limiter.js';
import { ReplicationRequestVerifier } from '../transport/replication-auth.js';
import {
  readPemFile,
  validateAdminBindAddress,
  validateFrontendBindAddress,
  validateHttpBindAddress,
  validateInternalBindAddress,
} from '../transport/security.js';
import type { ServerConfig } from './config.js';

/** Loads the frontend authorization provider, then checks every gRPC bind address this role listens on. */
export async function loadAuthorizationAndValidateGrpcBindAddresses(
  config: ServerConfig,
): Promise<AuthorizationProvider | undefined> {
  const { roles } = config;
  const authorizationProvider = roles.runsFrontend ? await authorizationProviderFromEnvironment() : undefined;
  if (roles.runsFrontend) validateFrontendBindAddress(config.frontendAddress, authorizationConfigured(authorizationProvider));
  if (roles.runsMatching) validateInternalBindAddress(config.matching.address, 'TEMPORAL_MATCHING_ADDRESS');
  if (roles.runsHistoryService) validateInternalBindAddress(config.history.address, 'TEMPORAL_HISTORY_ADDRESS');
  if (roles.runsInternalHistoryApi) {
    validateInternalBindAddress(config.history.serviceAddress, 'TEMPORAL_HISTORY_SERVICE_ADDRESS');
  }
  if (roles.runsAdminService) validateAdminBindAddress(config.adminAddress);
  return authorizationProvider;
}

export interface HttpIngressSecurity {
  authorizationProvider: AuthorizationProvider | undefined;
  /** The HTTPS key pair, read once at startup; undefined serves plain HTTP. */
  tlsOptions: { cert: Buffer; key: Buffer } | undefined;
  /** Peer policy for bearer-token routes (REST API, Nexus endpoints). */
  apiPeerPolicy: HttpPeerPolicy;
  /** Peer policy for routes that authenticate with their own tokens or signatures (Nexus callbacks, replication). */
  callbackPeerPolicy: HttpPeerPolicy;
  nexusCallbackLimiter: KeyedTokenBucketLimiter | undefined;
  replicationVerifier: ReplicationRequestVerifier | undefined;
}

/** Reads the HTTP TLS files, checks the HTTP bind address, and builds the HTTP ingress peer policies and limits. */
export function prepareHttpIngressSecurity(
  config: ServerConfig,
  authorizationProvider: AuthorizationProvider | undefined,
): HttpIngressSecurity {
  const { http } = config;
  const tlsOptions = http.tlsEnabled ? {
    cert: readPemFile('TEMPORAL_HTTP_TLS_CERT_FILE', http.tlsCertificatePath!),
    key: readPemFile('TEMPORAL_HTTP_TLS_KEY_FILE', http.tlsPrivateKeyPath!),
  } : undefined;
  if (config.roles.runsHttpIngress) {
    validateTrustedProxyCidrs(http.trustedProxies);
    validateHttpBindAddress(http.host, {
      tlsEnabled: http.tlsEnabled,
      trustProxyTls: http.trustProxyTls,
      trustedProxyCount: http.trustedProxies.length,
      hasAuthorizationProvider: authorizationConfigured(authorizationProvider),
    });
  }
  const apiPeerPolicy: HttpPeerPolicy = {
    trustProxyTls: http.trustProxyTls,
    trustedProxyCidrs: http.trustedProxies,
    trustLoopback: http.trustLoopback ??
      defaultTrustLoopback(http.trustProxyTls, authorizationConfigured(authorizationProvider)),
  };
  const callbackPeerPolicy: HttpPeerPolicy = {
    trustProxyTls: http.trustProxyTls,
    trustedProxyCidrs: http.trustedProxies,
    trustLoopback: http.trustLoopback ?? !http.trustProxyTls,
  };
  const { callbackRatePerNamespace, callbackBurstPerNamespace } = config.nexus;
  const nexusCallbackLimiter = callbackRatePerNamespace > 0 && callbackBurstPerNamespace !== undefined
    ? new KeyedTokenBucketLimiter({
      ratePerSecond: callbackRatePerNamespace,
      burst: callbackBurstPerNamespace,
      maxKeys: 10_000,
    })
    : undefined;
  const replicationVerifier = config.replicationAuth
    ? new ReplicationRequestVerifier(config.replicationAuth)
    : undefined;
  return {
    authorizationProvider,
    tlsOptions,
    apiPeerPolicy,
    callbackPeerPolicy,
    nexusCallbackLimiter,
    replicationVerifier,
  };
}
