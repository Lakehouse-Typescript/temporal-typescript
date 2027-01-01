# Security

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md) · [Guide](usage.md)

[Threat model](#threat-model) · [Network exposure](#network-exposure) · [Internal identity](#internal-identity) · [Authentication failures and rate limits](#authentication-failures-and-rate-limits) · [Outbound requests](#outbound-requests) · [Archival destinations](#archival-destinations) · [Cross-cluster replication](#cross-cluster-replication) · [Worker compute providers](#worker-compute-providers) · [Reporting a vulnerability](#reporting-a-vulnerability) · [RPC authorization](#rpc-authorization)

This page describes who the server trusts, which boundary enforces each trust decision, and what an operator must configure before exposing it beyond loopback.

## Threat model

| Actor | Scope of trust | How the boundary is enforced |
| --- | --- | --- |
| Operator | Full control over the server | Protect the process environment and configuration files as administrative credentials. |
| Other server processes in the cluster | Internal RPCs and forwarded caller identity | Server identities apply only to the internal APIs. |
| Remote cluster (replication peer) | Snapshots signed as that peer | Give each peer a separate key to bind signatures to that peer. See [Cross-cluster replication](#cross-cluster-replication). |
| Authenticated client or worker | Namespaces and roles granted by its token | The server controls internal metadata and access to its filesystem, network, and cloud credentials. |
| Namespace administrator | Namespace configuration | The operator chooses archival destinations, controls outbound access, and registers Nexus external endpoints. |
| Anyone who can reach a port | Network connectivity alone grants zero privileges | Each listener applies the checks below. |

The public client, internal service, readiness, and metrics ports bind to loopback by default for local development. Readiness endpoints return only a serving status. Set `TEMPORAL_HEALTH_HOST=0.0.0.0` for container probes or use `TEMPORAL_MATCHING_HEALTH_HOST` for the matching role. The server checks the following protections at startup before opening a network-facing client or internal port.

## Network exposure

| Port (default) | Purpose | Required for a non-loopback bind |
| --- | --- | --- |
| 7233 gRPC | Client and worker API | Authorization (`TEMPORAL_AUTH_*` or an auth module) and TLS |
| 7243 HTTP | REST/JSON API, Nexus endpoints and callbacks, signed cluster replication | Authorization plus either HTTPS or a trusted TLS-terminating proxy (`TEMPORAL_HTTP_API_TRUST_PROXY=true` and `TEMPORAL_HTTP_API_TRUSTED_PROXIES`) |
| 7234, 7235, 7236, 7237 gRPC | Internal History, Matching, and Admin APIs | Mutual TLS and `TEMPORAL_INTERNAL_ALLOWED_CLIENT_NAMES` |
| 9090 HTTP | Prometheus metrics | `TEMPORAL_METRICS_BEARER_TOKEN` (32 bytes or more) |
| 7260, 7261 HTTP | Health checks | Report only serving status; set the health host setting to choose the bind address |

The public gRPC port has a smaller maximum message size than internal ports, a per-connection stream limit, keepalive enforcement, and idle-connection limits (see `TEMPORAL_FRONTEND_GRPC_*`).

## Internal identity

Internal ports accept a call only when the caller presents a client certificate signed by the internal CA (`TEMPORAL_INTERNAL_TLS_CA_FILE`) whose SAN DNS name, SAN URI, or common name is in `TEMPORAL_INTERNAL_ALLOWED_CLIENT_NAMES`. Internal TLS files default to the public gRPC TLS files. Use a separate CA to reserve internal ports for certificates issued to cluster services.

After the API role authenticates a caller, it forwards the caller's identity to History in `temporal-forwarded-principal-*` metadata, which History trusts. The public gRPC and HTTP ingress strip those keys and `temporal-principal-type` from every incoming request. This reserves identity assertions for the authenticated API role.

## Authentication failures and rate limits

The server rate-limits authentication errors by credential fingerprint and falls back to the peer host for requests that omit a recognized credential header (`TEMPORAL_AUTH_MAX_FAILURES_PER_MINUTE`). The `caller-type: operator` priority hint is honored only for an authenticated caller with an admin role. Namespace rate-limit buckets are bounded, with least-recently-used eviction.

The HTTP ingress caps concurrent REST/JSON and Nexus dispatch requests per process with `TEMPORAL_HTTP_MAX_CONCURRENT_REQUESTS`. Inbound HTTP bodies share the process-wide `TEMPORAL_HTTP_MAX_IN_FLIGHT_BODY_BYTES` budget. Nexus completion callbacks also have their own process-wide request cap (`TEMPORAL_NEXUS_CALLBACK_MAX_CONCURRENT_REQUESTS`) and per-namespace rate limit. When a concurrency or body-byte budget is full, the ingress responds with HTTP 503 and a retry hint. An individual body can use its route's configured size limit while it is the only body holding the budget.

## Outbound requests

The server makes HTTP requests on behalf of namespaces: Nexus external endpoints, completion callbacks, and Nexus HTTP callbacks.

- Callback destinations must match the namespace's `callback.allowedAddresses` patterns.
- Outbound requests stay scoped to the configured destination, and redirect status codes are handled as endpoint responses.
- Before forwarding to a worker or external endpoint, Nexus strips the caller's `Authorization`, `Cookie`, `Proxy-*`, `Forwarded`, or `X-Forwarded-*` headers and all internal identity metadata.
- Callback URLs are checked against the Namespace's `callback.allowedAddresses` rules when registered and immediately before delivery. Private, loopback, link-local, and cloud-metadata destinations use an exact host-and-port match: `10.0.0.5:*` covers every port, while `callbacks.internal:443` covers port 443. Wildcard hostname patterns can serve public destinations. Public-destination checks resolve hostnames at connection time and inspect every DNS answer before sending; exact allow-list matches permit intentionally configured private targets. These checks cover completion callbacks and callback URLs on inbound Nexus HTTP requests.
- Nexus HTTP proxying returns endpoint status codes and approved response headers to the HTTP caller; callback delivery applies its HTTP response policy to each returned status. Callback requests validate the address used by the socket, keeping destination checks aligned with the connection when DNS answers change.
- The same connection-time checks apply when starting or cancelling Nexus operations and when proxying inbound Nexus HTTP requests to external endpoints. Only operators can register endpoints, so any public destination is allowed. For private, loopback, link-local, and cloud-metadata destinations, name the host exactly in `TEMPORAL_NEXUS_EXTERNAL_ENDPOINT_ALLOWED_ADDRESSES` and match the URL's port. Use `host:*` for all ports. The server rejects wildcard hostnames in this setting at startup. A blocked destination ends the operation or cancel request immediately, with zero retries. Namespace callbacks use their own separate allow-list.
- The server controls connection-level headers such as `Host`, `Content-Length`, and `Transfer-Encoding` on external requests and filters these fields from workflow-supplied Nexus headers.

## Archival destinations

Archival reads and writes use the server's filesystem access and cloud credentials. The operator sets the destinations available to namespace administrators. Namespaces may archive only under the default archival directories (`TEMPORAL_HISTORY_ARCHIVAL_DIRECTORY`, `TEMPORAL_VISIBILITY_ARCHIVAL_DIRECTORY`) or under a prefix listed in `TEMPORAL_ARCHIVAL_ALLOWED_URIS`, for example `file:///var/lib/temporal/archive,s3://archive-bucket/temporal`. `*` allows any destination. The check runs when a namespace is registered or updated and again before each archive operation. Custom URI schemes are served by storage providers the operator registered, so they are allowed.

## Cross-cluster replication

Replication requests carry a signed header covering a timestamp, a nonce, the sender cluster, the body length, and its SHA-256 digest. The receiver verifies the signature before reading the body, rejects requests outside `TEMPORAL_REPLICATION_MAX_CLOCK_SKEW`, rejects replayed nonces, caps concurrent requests, and requires HTTPS for non-loopback peers. It also rejects a body whose `senderClusterName` differs from the signed sender.

Configure a unique key for each pair of clusters in `TEMPORAL_REPLICATION_CLUSTER_SECRETS`. On each side, list the other cluster’s name and the key the two share. For a peer with its own entry, the receiver accepts signatures only from keys listed for that peer, excluding the shared secret. This binds the identity to the pair, so a key for A and B applies only to that pair. A global namespace requires either a dedicated key or a configured shared secret for each remote cluster.

`TEMPORAL_REPLICATION_SHARED_SECRET` supports legacy peers omitted from `TEMPORAL_REPLICATION_CLUSTER_SECRETS`. It signs and verifies traffic for those peers. Any holder can claim the identity of any legacy peer. Other peers using the same shared secret can accept the same request until its timestamp expires. Move every peer to a per-cluster key, then remove the shared secret.

To rotate a per-cluster key without downtime, list keys with the current key first: every listed key is accepted, and the first one signs. On both clusters of the pair, set `[old, new]`, then `[new, old]`, then `[new]`. To move a pair from the shared secret to its own key the same way, use the shared secret as `old`. `TEMPORAL_REPLICATION_PREVIOUS_SHARED_SECRETS` rotates the legacy shared secret. Requests that fail authentication while the two clusters disagree stay in the replication outbox and are retried.

**Key rotation and version compatibility.** Each cluster pair shares a symmetric HMAC key. If a cluster is compromised, treat every key it shares as exposed and rotate each one on its peer. You can adopt per-cluster keys one pair at a time because the signature format stays the same. An earlier release changed that format, so check that all clusters in the replication group use the same signature format before upgrading.

## Worker compute providers

The worker controller can start workers in AWS (ECS, Lambda, AgentCore) and Google Cloud Run on behalf of namespaces.

- AWS providers assume roles with the server-assigned namespace ID as the ExternalId. Configure the role trust policy to require that value with an `aws:ExternalId` condition. Set the optional legacy `role_external_id` config value to the namespace ID, or omit it and let the server supply the value.
- To enable Cloud Run, the operator lists allowed projects (`TEMPORAL_WORKER_CONTROLLER_GCP_ALLOWED_PROJECTS`) and, for impersonation, allowed service accounts (`TEMPORAL_WORKER_CONTROLLER_GCP_ALLOWED_SERVICE_ACCOUNTS`).

## Reporting a vulnerability

Report vulnerabilities directly to the maintainers through a private channel.

## RPC authorization

The client-facing Workflow, Operator, and Test services accept bearer-token authorization. Set `TEMPORAL_AUTH_JWKS_URL`, `TEMPORAL_AUTH_ISSUER`, and `TEMPORAL_AUTH_AUDIENCE` to enable the built-in JWT provider. JWKS keys are cached and refreshed as keys rotate, and each download accepts up to 1 MiB by default. Set `TEMPORAL_AUTH_JWKS_MAX_RESPONSE_BYTES` for providers that publish a larger key set. Tokens use the configured permissions claim, which defaults to an array of entries such as `orders:read`, `orders:write`, `orders:worker`, `orders:admin`, or `temporal-system:read`. Namespace roles authorize RPCs in their named namespace. `temporal-system` roles authorize cluster-scoped RPCs. Add a namespace role to grant access to its data. HTTP requests to a Nexus endpoint need the `worker` role in its target namespace, or the system `worker` role when the endpoint has an external URL; requests that name a namespace and task queue need `write` in that namespace. Namespace principals can read system information during the SDK connection handshake. Roles are hierarchical: `worker` includes `read`, `write` includes `worker`, and `admin` includes all permissions in their scope. Multiple entries for one scope combine to the highest role granted, and role names are case-insensitive. Read permissions allow inspecting namespace data, worker permissions allow polling and completing worker tasks, write permissions allow workflow changes, and admin permissions allow all operations in their scope. Health checks remain available for readiness probes. Failed authentication budgets use a fingerprint of the presented credential, so callers behind a shared proxy have independent limits.

Custom providers load through `TEMPORAL_AUTH_MODULES`. Each module exports `registerAuthorization(registry)` and registers an object with `authenticate(context)` and `authorize(claims, target, context)` methods. The target includes the full gRPC API name, method, namespace, and request. Set `principalType: 'temporal'` on authenticated claims to identify server-created workers in Worker visibility APIs and assign their internal queue polls to the dedicated concurrency budget; other authenticated principals are treated as user workers. The built-in JWT provider can run alongside custom providers; authentication tries JWT first and then modules in listed order, and the provider that authenticates makes the authorization decision. Workflow-issued child starts, external signals, and cancellation requests stay within the source workflow's namespace; cross-namespace requests complete with the namespace-not-found cause. Visibility queries are bounded to 16,384 characters and 4,096 tokens to keep query work predictable across storage backends. Public Workflow and Operator API requests accept Temporal `Payload.data` fields up to 2 MiB by default; set `TEMPORAL_MAX_PAYLOAD_BYTES` to tune the limit for your deployment. The client listener defaults to loopback; a network-facing client listener uses a registered provider and gRPC TLS. Network-facing internal History, Matching, and Admin listeners use mutual TLS with trusted client roots.
