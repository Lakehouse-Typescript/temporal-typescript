# Security

This page describes who the server trusts, which boundary enforces each trust decision, and what an operator must configure before exposing it beyond loopback.

## Threat model

| Actor | Trusted with | Not trusted with |
| --- | --- | --- |
| Operator (process environment, config files) | Everything | — |
| Other server processes in the cluster | Internal RPCs and forwarded caller identity | Nothing beyond the internal APIs |
| Remote cluster (replication peer) | Replication snapshots it signs as itself | Speaking for another cluster, when each peer has its own key (see [Cross-cluster replication](#cross-cluster-replication)) |
| Authenticated client or worker | The namespaces and roles its token grants | Other namespaces; internal metadata; the server's filesystem, network position, and cloud credentials |
| Namespace administrator | Namespace configuration | Choosing where the server writes archives or which hosts it calls; Nexus external endpoints are registered by an operator |
| Anyone who can reach a port | Nothing | Everything |

With no configuration the public client, internal service, readiness, and metrics ports bind to loopback, which suits local development. Readiness endpoints return only a serving status. Set `TEMPORAL_HEALTH_HOST=0.0.0.0` for container probes or use `TEMPORAL_MATCHING_HEALTH_HOST` for the matching role. Every non-loopback bind of a client or internal port requires the protections below, and the server refuses to start without them.

## Network exposure

| Port (default) | Purpose | Required for a non-loopback bind |
| --- | --- | --- |
| 7233 gRPC | Client and worker API | Authorization (`TEMPORAL_AUTH_*` or an auth module) and TLS |
| 7243 HTTP | REST/JSON API, Nexus endpoints and callbacks, signed cluster replication | Authorization and TLS, or a trusted TLS-terminating proxy (`TEMPORAL_HTTP_API_TRUST_PROXY`) |
| 7234, 7235, 7236, 7237 gRPC | Internal History, Matching, and Admin APIs | Mutual TLS and `TEMPORAL_INTERNAL_ALLOWED_CLIENT_NAMES` |
| 9090 HTTP | Prometheus metrics | `TEMPORAL_METRICS_BEARER_TOKEN` (32 bytes or more) |
| 7260, 7261 HTTP | Health checks | Report only serving status; set the health host setting to choose the bind address |

The public gRPC port has a smaller maximum message size than internal ports, a per-connection stream limit, keepalive enforcement, and idle-connection limits (see `TEMPORAL_FRONTEND_GRPC_*`).

## Internal identity

Internal ports accept a call only when the caller presents a client certificate signed by the internal CA (`TEMPORAL_INTERNAL_TLS_CA_FILE`) whose SAN DNS name, SAN URI, or common name is in `TEMPORAL_INTERNAL_ALLOWED_CLIENT_NAMES`. Internal TLS files default to the public gRPC TLS files; use a separate CA so a client certificate for the public API cannot call internal ports.

After the API role authenticates a caller, it forwards the caller's identity to History in `temporal-forwarded-principal-*` metadata, which History trusts. The public gRPC and HTTP ingress strip those keys and `temporal-principal-type` from every incoming request, so a client cannot assert an identity.

## Authentication failures and rate limits

Failed authentications are limited per credential fingerprint, with the peer host as a fallback when a request carries no recognized credential header (`TEMPORAL_AUTH_MAX_FAILURES_PER_MINUTE`). The `caller-type: operator` priority hint is honored only for an authenticated caller with an admin role. Namespace rate-limit buckets are bounded, with least-recently-used eviction.

The HTTP ingress caps concurrent REST/JSON and Nexus dispatch requests per process with `TEMPORAL_HTTP_MAX_CONCURRENT_REQUESTS`. Inbound HTTP bodies share the process-wide `TEMPORAL_HTTP_MAX_IN_FLIGHT_BODY_BYTES` budget. Nexus completion callbacks also have their own process-wide request cap (`TEMPORAL_NEXUS_CALLBACK_MAX_CONCURRENT_REQUESTS`) and per-namespace rate limit. When a concurrency or body-byte budget is full, the ingress responds with HTTP 503 and a retry hint. An individual body can use its route's configured size limit while it is the only body holding the budget.

## Outbound requests

The server makes HTTP requests on behalf of namespaces: Nexus external endpoints, completion callbacks, and Nexus HTTP callbacks.

- Callback destinations must match the namespace's `callback.allowedAddresses` patterns.
- Outbound requests stay scoped to the configured destination, and redirect status codes are handled as endpoint responses.
- Nexus forwarding never copies the caller's `Authorization`, `Cookie`, `Proxy-*`, `Forwarded`, or `X-Forwarded-*` headers, or internal identity metadata, to the handling worker or to an external endpoint.
- Callback URLs are checked against the Namespace's `callback.allowedAddresses` rules when registered and immediately before delivery. Private, loopback, link-local, and cloud-metadata destinations use an exact host-and-port match: `10.0.0.5:*` covers every port, while `callbacks.internal:443` covers port 443. Wildcard hostname patterns can serve public destinations. Public-destination checks resolve hostnames at connection time and inspect every DNS answer before sending; exact allow-list matches permit intentionally configured private targets. These checks cover completion callbacks and callback URLs on inbound Nexus HTTP requests.
- Nexus HTTP proxying returns endpoint status codes and approved response headers to the HTTP caller; callback delivery applies its HTTP response policy to each returned status. Callback requests validate the address used by the socket, keeping destination checks aligned with the connection when DNS answers change.
- Requests to Nexus external endpoints (operation start, cancel, and inbound Nexus HTTP requests proxied to an external endpoint) go through the same connection-time check. Any public destination is allowed, because only an operator can register an endpoint. A private, loopback, link-local, or cloud-metadata destination is refused unless a `TEMPORAL_NEXUS_EXTERNAL_ENDPOINT_ALLOWED_ADDRESSES` rule names the host exactly; the rule syntax is the callback syntax, and a rule's port must match the URL's port (`host:*` allows any port). A wildcard host rule could never take effect, so a process that sends these requests refuses to start with one. A refused request fails the operation or cancel request without retrying. This list is separate from the callback allow-list, so letting an endpoint reach an internal host does not let namespace callbacks reach it.
- Nexus headers a workflow sets never set connection-level headers such as `Host`, `Content-Length`, or `Transfer-Encoding` on requests to external endpoints.

## Archival destinations

Archival writes and reads use the server's own filesystem access and cloud credentials, so a namespace administrator must not choose an arbitrary destination. Namespaces may archive only under the default archival directories (`TEMPORAL_HISTORY_ARCHIVAL_DIRECTORY`, `TEMPORAL_VISIBILITY_ARCHIVAL_DIRECTORY`) or under a prefix listed in `TEMPORAL_ARCHIVAL_ALLOWED_URIS`, for example `file:///var/lib/temporal/archive,s3://archive-bucket/temporal`. `*` allows any destination. The check runs when a namespace is registered or updated and again before each archive operation. Custom URI schemes are served by storage providers the operator registered, so they are allowed.

## Cross-cluster replication

Replication requests carry a signed header covering a timestamp, a nonce, the sender cluster, the body length, and its SHA-256 digest. The receiver verifies the signature before reading the body, rejects requests outside `TEMPORAL_REPLICATION_MAX_CLOCK_SKEW`, rejects replayed nonces, caps concurrent requests, and requires HTTPS for non-loopback peers. It also rejects a body whose `senderClusterName` differs from the signed sender.

Configure a separate key for each pair of clusters with `TEMPORAL_REPLICATION_CLUSTER_SECRETS`: each cluster lists every remote cluster with the key it shares with that cluster, and the two clusters of a pair configure the same key. A request that names cluster B as its sender is accepted only when it is signed with a key listed for B, so cluster A cannot use its own key to claim to be B, and a cluster cannot reuse the key it shares with this cluster to impersonate this cluster to a third one. A cluster that has its own keys is never accepted with the shared secret. A global namespace can include a remote cluster only when that cluster has its own key or the shared secret is set.

`TEMPORAL_REPLICATION_SHARED_SECRET` is the legacy configuration, kept for backward compatibility: it signs requests to, and verifies requests from, remote clusters that have no entry in `TEMPORAL_REPLICATION_CLUSTER_SECRETS`. Any cluster that holds the shared secret can claim to be any cluster without its own key, and a request signed with it for one cluster is also accepted by every other cluster without its own key until its timestamp expires. Move every peer to a per-cluster key, then remove the shared secret.

To rotate a per-cluster key without downtime, list keys with the current key first: every listed key is accepted, and the first one signs. On both clusters of the pair, set `[old, new]`, then `[new, old]`, then `[new]`. To move a pair from the shared secret to its own key the same way, use the shared secret as `old`. `TEMPORAL_REPLICATION_PREVIOUS_SHARED_SECRETS` rotates the legacy shared secret. Requests that fail authentication while the two clusters disagree stay in the replication outbox and are retried.

**Key rotation and version compatibility.** Each cluster pair shares a symmetric HMAC key. If a cluster is compromised, treat every key it shares as exposed and rotate each one on its peer. You can adopt per-cluster keys one pair at a time because the signature format stays the same. An earlier release changed that format, so check that all clusters in the replication group use the same signature format before upgrading.

## Worker compute providers

The worker controller can start workers in AWS (ECS, Lambda, AgentCore) and Google Cloud Run on behalf of namespaces.

- AWS providers assume roles with the server-assigned namespace ID as the ExternalId. Configure the role trust policy to require that value with an `aws:ExternalId` condition. Set the optional legacy `role_external_id` config value to the namespace ID, or omit it and let the server supply the value.
- The Cloud Run provider refuses to act until the operator lists allowed projects (`TEMPORAL_WORKER_CONTROLLER_GCP_ALLOWED_PROJECTS`) and, for impersonation, allowed service accounts (`TEMPORAL_WORKER_CONTROLLER_GCP_ALLOWED_SERVICE_ACCOUNTS`).

## Reporting a vulnerability

Report vulnerabilities privately to the maintainers rather than in a public issue.

## RPC authorization

The client-facing Workflow, Operator, and Test services accept bearer-token authorization. Set `TEMPORAL_AUTH_JWKS_URL`, `TEMPORAL_AUTH_ISSUER`, and `TEMPORAL_AUTH_AUDIENCE` to enable the built-in JWT provider. JWKS keys are cached and refreshed as keys rotate, and each download accepts up to 1 MiB by default. Set `TEMPORAL_AUTH_JWKS_MAX_RESPONSE_BYTES` for providers that publish a larger key set. Tokens use the configured permissions claim, which defaults to an array of entries such as `orders:read`, `orders:write`, `orders:worker`, `orders:admin`, or `temporal-system:read`. Namespace roles authorize RPCs in their named namespace. `temporal-system` roles authorize cluster-scoped RPCs. Add a namespace role to grant access to its data. HTTP requests to a Nexus endpoint need the `worker` role in its target namespace, or the system `worker` role when the endpoint has an external URL; requests that name a namespace and task queue need `write` in that namespace. Namespace principals can read system information during the SDK connection handshake. Roles are hierarchical: `worker` includes `read`, `write` includes `worker`, and `admin` includes all permissions in their scope. Multiple entries for one scope combine to the highest role granted, and role names are case-insensitive. Read permissions allow inspecting namespace data, worker permissions allow polling and completing worker tasks, write permissions allow workflow changes, and admin permissions allow all operations in their scope. Health checks remain available for readiness probes. Failed authentication budgets use a fingerprint of the presented credential, so callers behind a shared proxy have independent limits.

Custom providers load through `TEMPORAL_AUTH_MODULES`. Each module exports `registerAuthorization(registry)` and registers an object with `authenticate(context)` and `authorize(claims, target, context)` methods. The target includes the full gRPC API name, method, namespace, and request. Set `principalType: 'temporal'` on authenticated claims to identify server-created workers in Worker visibility APIs and assign their internal queue polls to the dedicated concurrency budget; other authenticated principals are treated as user workers. The built-in JWT provider can run alongside custom providers; authentication tries JWT first and then modules in listed order, and the provider that authenticates makes the authorization decision. Workflow-issued child starts, external signals, and cancellation requests stay within the source workflow's namespace; cross-namespace requests complete with the namespace-not-found cause. Visibility queries are bounded to 16,384 characters and 4,096 tokens to keep query work predictable across storage backends. Public Workflow and Operator API requests accept Temporal `Payload.data` fields up to 2 MiB by default; set `TEMPORAL_MAX_PAYLOAD_BYTES` to tune the limit for your deployment. The client listener defaults to loopback; a network-facing client listener uses a registered provider and gRPC TLS. Network-facing internal History, Matching, and Admin listeners use mutual TLS with trusted client roots.
