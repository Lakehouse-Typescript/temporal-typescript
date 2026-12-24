import { readFileSync } from 'node:fs';
import { ChannelCredentials, ServerCredentials, type ServerInterceptor } from '@grpc/grpc-js';
import { envBoolean, EnvironmentConfigError, envList, type Environment } from '../config/env.js';
import { internalIdentityInterceptor } from './internal-identity.js';
import { isLoopbackHost as isLoopbackNetworkHost } from './network-address.js';

interface GrpcTlsConfig {
  serverCertificate: Buffer | undefined;
  serverPrivateKey: Buffer | undefined;
  trustedRoots: Buffer | undefined;
  clientCertificate: Buffer | undefined;
  clientPrivateKey: Buffer | undefined;
  requireClientCertificate: boolean;
  outboundTlsEnabled: boolean;
}

export interface GrpcSecurityConfig {
  /** Public client-facing frontend listener and channels to remote clusters' frontends. */
  frontend: GrpcTlsConfig;
  /** History, Matching, internal History API, and Admin listeners plus the channels between them. */
  internal: GrpcTlsConfig;
  /** Client-certificate identities (SAN DNS/URI or CN) allowed to call internal listeners. */
  internalAllowedClientNames: string[];
}

/** Reads the PEM file at `path`, which `setting` names; a file that cannot be used is a configuration error. */
export function readPemFile(setting: string, path: string): Buffer {
  let contents: string;
  try {
    contents = readFileSync(path, 'utf8');
  } catch (error) {
    const reason = error instanceof Error ? error.message : String(error);
    throw new EnvironmentConfigError(setting, `${setting} cannot be read: ${reason}`);
  }
  if (!contents.trim()) throw new EnvironmentConfigError(setting, `${setting} points to an empty PEM file`);
  if (!contents.includes('-----BEGIN ')) throw new EnvironmentConfigError(setting, `${setting} is not a PEM file: ${path}`);
  return Buffer.from(contents);
}

function readOptionalPemFile(env: Environment, setting: string): Buffer | undefined {
  const path = env[setting]?.trim();
  return path ? readPemFile(setting, path) : undefined;
}

function requirePair(first: Buffer | undefined, second: Buffer | undefined, setting: string): void {
  if (Boolean(first) !== Boolean(second)) throw new Error(`${setting} must be configured together with its matching file`);
}

function bindHost(address: string): string {
  const closingBracket = address.startsWith('[') ? address.indexOf(']') : -1;
  return (closingBracket >= 0
    ? address.slice(1, closingBracket)
    : address.slice(0, address.lastIndexOf(':'))).toLowerCase();
}

export function isLoopbackHost(host: string): boolean {
  return isLoopbackNetworkHost(host);
}

export function isLoopbackBindAddress(address: string): boolean {
  return isLoopbackHost(bindHost(address));
}

export function loadGrpcSecurityConfig(env: Environment = process.env): GrpcSecurityConfig {
  const serverCertificate = readOptionalPemFile(env, 'TEMPORAL_GRPC_TLS_CERT_FILE');
  const serverPrivateKey = readOptionalPemFile(env, 'TEMPORAL_GRPC_TLS_KEY_FILE');
  const trustedRoots = readOptionalPemFile(env, 'TEMPORAL_GRPC_TLS_CA_FILE');
  const clientCertificate = readOptionalPemFile(env, 'TEMPORAL_GRPC_TLS_CLIENT_CERT_FILE');
  const clientPrivateKey = readOptionalPemFile(env, 'TEMPORAL_GRPC_TLS_CLIENT_KEY_FILE');
  requirePair(serverCertificate, serverPrivateKey, 'TEMPORAL_GRPC_TLS_CERT_FILE and TEMPORAL_GRPC_TLS_KEY_FILE');
  requirePair(clientCertificate, clientPrivateKey, 'TEMPORAL_GRPC_TLS_CLIENT_CERT_FILE and TEMPORAL_GRPC_TLS_CLIENT_KEY_FILE');

  const requireClientCertificate = envBoolean('TEMPORAL_GRPC_TLS_REQUIRE_CLIENT_CERT', false, env);
  if (requireClientCertificate && !trustedRoots) {
    throw new Error('TEMPORAL_GRPC_TLS_CA_FILE is required when client certificates are required');
  }
  const outboundTlsEnabled = envBoolean('TEMPORAL_GRPC_TLS_ENABLED', false, env) ||
    Boolean(serverCertificate || trustedRoots || clientCertificate);
  const frontend: GrpcTlsConfig = {
    serverCertificate,
    serverPrivateKey,
    trustedRoots,
    clientCertificate,
    clientPrivateKey,
    requireClientCertificate,
    outboundTlsEnabled,
  };

  const internalServerCertificate = readOptionalPemFile(env, 'TEMPORAL_INTERNAL_TLS_CERT_FILE');
  const internalServerPrivateKey = readOptionalPemFile(env, 'TEMPORAL_INTERNAL_TLS_KEY_FILE');
  const internalTrustedRoots = readOptionalPemFile(env, 'TEMPORAL_INTERNAL_TLS_CA_FILE');
  const internalClientCertificate = readOptionalPemFile(env, 'TEMPORAL_INTERNAL_TLS_CLIENT_CERT_FILE');
  const internalClientPrivateKey = readOptionalPemFile(env, 'TEMPORAL_INTERNAL_TLS_CLIENT_KEY_FILE');
  requirePair(internalServerCertificate, internalServerPrivateKey,
    'TEMPORAL_INTERNAL_TLS_CERT_FILE and TEMPORAL_INTERNAL_TLS_KEY_FILE');
  requirePair(internalClientCertificate, internalClientPrivateKey,
    'TEMPORAL_INTERNAL_TLS_CLIENT_CERT_FILE and TEMPORAL_INTERNAL_TLS_CLIENT_KEY_FILE');
  const internalAllowedClientNames = envList('TEMPORAL_INTERNAL_ALLOWED_CLIENT_NAMES', env);
  const internalSpecificTls = Boolean(internalServerCertificate || internalTrustedRoots || internalClientCertificate);

  const internalServerPair = internalServerCertificate
    ? { certificate: internalServerCertificate, privateKey: internalServerPrivateKey }
    : { certificate: serverCertificate, privateKey: serverPrivateKey };
  const internalClientPair = internalClientCertificate
    ? { certificate: internalClientCertificate, privateKey: internalClientPrivateKey }
    : { certificate: clientCertificate, privateKey: clientPrivateKey };
  const internalRoots = internalTrustedRoots ?? trustedRoots;
  const internalRequireClientCertificate = envBoolean(
    'TEMPORAL_INTERNAL_TLS_REQUIRE_CLIENT_CERT',
    requireClientCertificate || Boolean(internalTrustedRoots) || internalAllowedClientNames.length > 0,
    env,
  );
  if (internalRequireClientCertificate && !internalRoots) {
    throw new Error('TEMPORAL_INTERNAL_TLS_CA_FILE (or TEMPORAL_GRPC_TLS_CA_FILE) is required when internal ' +
      'listeners require client certificates');
  }
  if (internalAllowedClientNames.length > 0 && !internalClientPair.certificate) {
    throw new Error('TEMPORAL_INTERNAL_ALLOWED_CLIENT_NAMES requires a client certificate for internal calls: ' +
      'configure TEMPORAL_INTERNAL_TLS_CLIENT_CERT_FILE and TEMPORAL_INTERNAL_TLS_CLIENT_KEY_FILE ' +
      '(or TEMPORAL_GRPC_TLS_CLIENT_CERT_FILE and TEMPORAL_GRPC_TLS_CLIENT_KEY_FILE)');
  }
  const internal: GrpcTlsConfig = {
    serverCertificate: internalServerPair.certificate,
    serverPrivateKey: internalServerPair.privateKey,
    trustedRoots: internalRoots,
    clientCertificate: internalClientPair.certificate,
    clientPrivateKey: internalClientPair.privateKey,
    requireClientCertificate: internalRequireClientCertificate,
    outboundTlsEnabled: envBoolean('TEMPORAL_INTERNAL_TLS_ENABLED', outboundTlsEnabled || internalSpecificTls, env),
  };
  if (internalAllowedClientNames.length > 0 && !internal.outboundTlsEnabled) {
    throw new Error('TEMPORAL_INTERNAL_ALLOWED_CLIENT_NAMES requires TLS on internal channels; ' +
      'TEMPORAL_INTERNAL_TLS_ENABLED must not be false');
  }
  return { frontend, internal, internalAllowedClientNames };
}

let processConfig: GrpcSecurityConfig | undefined;

/** The gRPC security settings of this process, read from its environment on first use. */
function currentConfig(): GrpcSecurityConfig {
  return processConfig ??= loadGrpcSecurityConfig();
}

/** Reads the settings again. Every server start does, so a program can set them after importing the package. */
export function reloadGrpcSecurityConfig(): void {
  processConfig = loadGrpcSecurityConfig();
}

/** In-process internal calls are available when the internal transport has no TLS policy. */
export function canUseInProcessInternalCalls(security: GrpcSecurityConfig = currentConfig()): boolean {
  return !security.internal.serverCertificate && !security.internal.outboundTlsEnabled &&
    !security.internal.requireClientCertificate && security.internalAllowedClientNames.length === 0;
}

function serverCredentials(tls: GrpcTlsConfig): ServerCredentials {
  if (!tls.serverCertificate || !tls.serverPrivateKey) return ServerCredentials.createInsecure();
  return ServerCredentials.createSsl(tls.trustedRoots ?? null, [{
    cert_chain: tls.serverCertificate,
    private_key: tls.serverPrivateKey,
  }], tls.requireClientCertificate);
}

function channelCredentials(tls: GrpcTlsConfig): ChannelCredentials {
  if (!tls.outboundTlsEnabled) return ChannelCredentials.createInsecure();
  return ChannelCredentials.createSsl(tls.trustedRoots, tls.clientPrivateKey, tls.clientCertificate);
}

/** Credentials for the public client-facing frontend listener. */
export function grpcServerCredentials(): ServerCredentials {
  return serverCredentials(currentConfig().frontend);
}

/** Credentials for the History, Matching, internal History API, and Admin listeners. */
export function grpcInternalServerCredentials(): ServerCredentials {
  return serverCredentials(currentConfig().internal);
}

/** Channel credentials for calls between this cluster's services (internal listeners). */
export function grpcChannelCredentials(): ChannelCredentials {
  return channelCredentials(currentConfig().internal);
}

/** Channel credentials for calls to another cluster's public frontend. */
export function grpcFrontendChannelCredentials(): ChannelCredentials {
  return channelCredentials(currentConfig().frontend);
}

/** Interceptors enforcing the internal client-certificate allow-list, when one is configured. */
export function internalGrpcServerInterceptors(): ServerInterceptor[] {
  const { internalAllowedClientNames } = currentConfig();
  return internalAllowedClientNames.length > 0 ? [internalIdentityInterceptor(internalAllowedClientNames)] : [];
}

export function validateFrontendBindAddress(address: string, hasAuthorizationProvider: boolean): void {
  if (isLoopbackBindAddress(address)) return;
  if (!hasAuthorizationProvider) {
    throw new Error('A non-loopback TEMPORAL_ADDRESS requires TEMPORAL_AUTH_JWKS_URL or TEMPORAL_AUTH_MODULES');
  }
  const { frontend } = currentConfig();
  if (!frontend.serverCertificate || !frontend.serverPrivateKey) {
    throw new Error('A non-loopback TEMPORAL_ADDRESS requires gRPC TLS certificate and key files');
  }
}

export function validateInternalBindAddressWithConfig(
  address: string,
  setting: string,
  securityConfig: GrpcSecurityConfig,
): void {
  const tls = securityConfig.internal;
  const allowList = securityConfig.internalAllowedClientNames;
  if (allowList.length > 0 && (!tls.serverCertificate || !tls.trustedRoots || !tls.requireClientCertificate)) {
    throw new Error('TEMPORAL_INTERNAL_ALLOWED_CLIENT_NAMES requires internal mutual TLS: configure ' +
      'TEMPORAL_INTERNAL_TLS_CERT_FILE, TEMPORAL_INTERNAL_TLS_KEY_FILE, and TEMPORAL_INTERNAL_TLS_CA_FILE ' +
      '(or the TEMPORAL_GRPC_TLS_* equivalents) with client certificates required');
  }
  if (isLoopbackBindAddress(address)) return;
  if (!tls.serverCertificate || !tls.trustedRoots || !tls.requireClientCertificate) {
    throw new Error(`A non-loopback ${setting} requires mutual TLS with a trusted client certificate ` +
      '(TEMPORAL_INTERNAL_TLS_CERT_FILE, TEMPORAL_INTERNAL_TLS_KEY_FILE, TEMPORAL_INTERNAL_TLS_CA_FILE, ' +
      'or the TEMPORAL_GRPC_TLS_* equivalents)');
  }
  if (allowList.length === 0) {
    throw new Error(`A non-loopback ${setting} requires TEMPORAL_INTERNAL_ALLOWED_CLIENT_NAMES to list the ` +
      'client-certificate identities (SAN DNS name, SAN URI, or CN) allowed to call internal services');
  }
}

export function validateInternalBindAddress(address: string, setting: string): void {
  validateInternalBindAddressWithConfig(address, setting, currentConfig());
}

export function validateAdminBindAddress(address: string): void {
  validateInternalBindAddress(address, 'TEMPORAL_ADMIN_ADDRESS');
}

export interface HttpBindSecurity {
  tlsEnabled: boolean;
  trustProxyTls: boolean;
  trustedProxyCount: number;
  hasAuthorizationProvider: boolean;
}

/**
 * Mirrors the gRPC frontend rule for the HTTP ingress: a network-facing listener needs an authorization provider
 * and either HTTPS or a trusted TLS-terminating proxy.
 */
export function validateHttpBindAddress(host: string, security: HttpBindSecurity): void {
  if (isLoopbackHost(host)) return;
  if (!security.hasAuthorizationProvider) {
    throw new Error('A non-loopback TEMPORAL_HTTP_HOST requires TEMPORAL_AUTH_JWKS_URL or TEMPORAL_AUTH_MODULES');
  }
  if (!security.tlsEnabled && !(security.trustProxyTls && security.trustedProxyCount > 0)) {
    throw new Error('A non-loopback TEMPORAL_HTTP_HOST requires HTTPS (TEMPORAL_HTTP_TLS_CERT_FILE and ' +
      'TEMPORAL_HTTP_TLS_KEY_FILE) or a trusted TLS-terminating proxy (TEMPORAL_HTTP_API_TRUST_PROXY with ' +
      'TEMPORAL_HTTP_API_TRUSTED_PROXIES)');
  }
}
