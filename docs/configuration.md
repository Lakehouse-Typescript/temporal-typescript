# Configuration

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md) · [Guide](usage.md)

The server is configured with environment variables, read at startup, and with a Temporal-format dynamic configuration file for settings that change at runtime (see [dynamic-config.md](dynamic-config.md)). Security-related settings are described in [security.md](security.md).

The server validates supplied values before startup. Defaults apply to omitted variables. For a malformed or out-of-range value the process exits with code 1 and names the variable in a single diagnostic line, `Invalid configuration: <message>`. Set `TEMPORAL_LOG_FORMAT=json` for a JSON line.

## Environment variables

| Variable | Default | Purpose |
| --- | --- | --- |
| `TEMPORAL_SERVICE_ROLE` | `all` | Starts the `all`, `api`, `history`, `matching`, or `worker` process role |
| `TEMPORAL_DYNAMIC_CONFIG_FILE_PATH` | — | YAML file with Temporal dynamic configuration values |
| `TEMPORAL_DYNAMIC_CONFIG_POLL_INTERVAL_MS` | `60000` | Poll interval for dynamic configuration reloads; minimum `5000` |
| `TEMPORAL_WORKER_CONTROLLER_MODULES` | — | Comma-separated modules that register worker compute providers or scaling algorithms |
| `TEMPORAL_WORKER_CONTROLLER_GCP_ALLOWED_PROJECTS` | — | Comma-separated GCP projects the Cloud Run worker provider may target; `*` allows any. When unset, the Cloud Run provider rejects every configuration |
| `TEMPORAL_WORKER_CONTROLLER_GCP_ALLOWED_SERVICE_ACCOUNTS` | — | Comma-separated service accounts the Cloud Run provider may impersonate, including delegates; `*` allows any. When unset, configurations that name a service account or delegates are rejected |
| `TEMPORAL_ENABLE_TEST_SERVICE` | `false` | Enables the TestService time-skipping RPCs and automatic timer skipping for new workflows |
| `TEMPORAL_TEST_SERVICE_RESET_ON_START` | `false` | Resets persisted PostgreSQL TestService clock state and pending sleeps at startup |
| `TEMPORAL_ENABLE_SINGLE_SESSION_WORKERS` | `false` | Enables exclusive worker-session queue placement |
| `TEMPORAL_ENABLE_MULTI_SESSION_WORKERS` | `false` | Enables shared worker-session queue placement with heartbeat recovery |
| `TEMPORAL_ENABLE_VERSION_REACTIVATION_SIGNALS` | `true` | Startup default for durable reactivation of inactive or drained Worker Deployment Versions; dynamic configuration takes precedence |
| `TEMPORAL_SESSION_WORKER_HEARTBEAT_TIMEOUT_MS` | `120000` | Idle interval in milliseconds before a multi-session worker binding is released |
| `TEMPORAL_ENABLE_WORKFLOW_TASK_COMPLETION_PAGINATION` | `false` | Global default for paginated Workflow Task completion |
| `TEMPORAL_WORKFLOW_TASK_HEARTBEAT_TIMEOUT` | `30m` | Startup default for the maximum time a Workflow may heartbeat with forced Workflow Tasks |
| `TEMPORAL_WORKFLOW_TASK_COMPLETION_PAGINATION_CONFIG` | — | JSON defaults and namespace overrides for pagination, heartbeat timeout, worker activity rescheduling, and namespace resource limits |
| `TEMPORAL_WORKFLOW_TASK_COMPLETION_BUFFER_SIZE_LIMIT` | `41943040` | Maximum buffered command bytes for one Workflow Task; `0` disables this limit |
| `TEMPORAL_WORKFLOW_TASK_COMPLETION_BUFFER_TOTAL_SIZE_LIMIT` | `1073741824` | Maximum buffered command bytes per History process; `0` disables this limit |
| `TEMPORAL_WORKFLOW_TASK_COMPLETION_BUFFER_NAMESPACE_RATIO` | `0.5` | Fraction of the process buffer limit available to one namespace |
| `TEMPORAL_WORKFLOW_TASK_COMPLETION_BUFFER_NEW_PAGINATION_RATIO` | `0.75` | Admission fraction for new paginations while in-flight paginations may use the full buffer limit |
| `TEMPORAL_ADDRESS` | `127.0.0.1:7233` | Client gRPC bind address; network-facing binds use configured authorization and gRPC TLS |
| `TEMPORAL_FRONTEND_HOST_ID` | Hostname, process ID, and random UUID | Unique identity recorded for this Frontend host lease |
| `TEMPORAL_FRONTEND_HOST_LEASE_MS` | `15000` | Frontend host membership lease duration in milliseconds; minimum `3000` |
| `TEMPORAL_FRONTEND_MEMBERSHIP_DEBUG` | `false` | Logs Frontend host membership refresh and release failures |
| `TEMPORAL_CLUSTER_MEMBERSHIP_LEASE_MS` | `15000` | Cluster service membership lease duration in milliseconds; from `3000` to `2147483647000` |
| `TEMPORAL_CLUSTER_MEMBERSHIP_DEBUG` | `false` | Logs cluster service membership refresh and release failures |
| `TEMPORAL_AUTH_JWKS_URL` | — | HTTPS JWKS endpoint used to verify bearer tokens |
| `TEMPORAL_AUTH_ISSUER` | — | Required issuer claim for bearer-token validation |
| `TEMPORAL_AUTH_AUDIENCE` | — | Required comma-separated audience values for bearer-token validation |
| `TEMPORAL_AUTH_PERMISSIONS_CLAIM` | `permissions` | JWT claim containing `<namespace>:<role>` permission entries |
| `TEMPORAL_AUTH_MAX_TOKEN_LIFETIME_SECONDS` | `3600` | Maximum accepted bearer-token lifetime |
| `TEMPORAL_AUTH_CLOCK_TOLERANCE_SECONDS` | `30` | Clock skew allowed when checking token timestamps |
| `TEMPORAL_AUTH_JWKS_TIMEOUT_MS` | `5000` | Timeout for fetching the configured JWKS document |
| `TEMPORAL_AUTH_JWKS_CACHE_MS` | `600000` | Maximum age of cached JWKS keys |
| `TEMPORAL_AUTH_JWKS_MAX_RESPONSE_BYTES` | `1048576` | Maximum JWKS response body size in bytes; configurable from 1 byte to 64 MiB |
| `TEMPORAL_AUTH_MODULES` | — | Comma-separated modules that export `registerAuthorization(registry)` and register a custom authorization provider |
| `TEMPORAL_MATCHING_ADDRESS` | `127.0.0.1:7235` | Internal Matching gRPC bind address |
| `TEMPORAL_MATCHING_TARGET` | `127.0.0.1:7235` | Matching gRPC address used by History and relational Worker roles |
| `TEMPORAL_MATCHING_TARGETS` | `TEMPORAL_MATCHING_TARGET` | Comma-separated Matching endpoints used for owner discovery and poll routing |
| `TEMPORAL_MATCHING_SERVICE_ADVERTISE_ADDRESS` | Matching bind address with wildcard binds published by hostname | Routable gRPC address advertised by each Matching host |
| `TEMPORAL_MATCHING_HOST_ID` | Hostname, process ID, and random UUID | Stable host ID that is unique among active Matching processes; a replacement can reuse it after the prior lease is released or expires |
| `TEMPORAL_MATCHING_HOST_LEASE_MS` | `15000` | Matching host lease duration in milliseconds; minimum `3000` |
| `TEMPORAL_MATCHING_MAX_PENDING_DISPATCH_BYTES` | `134217728` | Maximum serialized Nexus and worker-command request bytes retained by one Matching process |
| `TEMPORAL_MATCHING_MAX_PENDING_DISPATCHES` | `10000` | Maximum pending Nexus and worker-command dispatches retained by one Matching process |
| `TEMPORAL_HISTORY_ADDRESS` | `127.0.0.1:7234` | Internal task-start History gRPC bind address hosted by the `all` or `history` role |
| `TEMPORAL_HISTORY_TARGET` | `127.0.0.1:7234` | Internal History gRPC address used by the API and Matching roles |
| `TEMPORAL_HISTORY_SERVICE_ADDRESS` | `127.0.0.1:7236` | Internal owner RPC bind address hosted by the `all`, `history`, and relational `worker` roles |
| `TEMPORAL_HISTORY_SERVICE_TARGET` | `127.0.0.1:7236` | Workflow and Operator gRPC address used by the API role |
| `TEMPORAL_HISTORY_SERVICE_ADVERTISE_ADDRESS` | `TEMPORAL_HISTORY_SERVICE_ADDRESS` with wildcard binds published by hostname | Cluster-routable internal History API address published with the History shard owner lease |
| `TEMPORAL_ADMIN_ADDRESS` | `127.0.0.1:7237` | Internal AdminService gRPC bind address hosted by the `all` or `history` role |
| `TEMPORAL_HTTP_HOST` | `127.0.0.1` | HTTP callback bind host |
| `TEMPORAL_HTTP_PORT` | `7243` | HTTP callback bind port |
| `TEMPORAL_ENABLE_HTTP_API` | `true` | Serves protobuf REST/JSON routes alongside the existing HTTP endpoints in the `all` and `api` roles |
| `TEMPORAL_HTTP_API_MAX_REQUEST_BYTES` | `10485760` | Maximum REST/JSON request body size; request values support up to 256 nesting levels |
| `TEMPORAL_HTTP_MAX_CONCURRENT_REQUESTS` | `32` | Per-process REST/JSON and Nexus requests handled at once; both routes share capacity and additional requests receive HTTP 503 with a retry hint |
| `TEMPORAL_HTTP_MAX_IN_FLIGHT_BODY_BYTES` | `512MiB` | Shared inbound HTTP body-byte budget across REST/JSON, Nexus, callbacks, and replication; an individual request can use its configured size limit while it is the only body holding capacity |
| `TEMPORAL_HTTP_API_REQUEST_TIMEOUT_MS` | `10000` | Deadline for each REST/JSON RPC, including request-body receipt and service handling |
| `TEMPORAL_HTTP_API_TRUST_PROXY` | `false` | Uses `X-Forwarded-For` and `X-Forwarded-Proto` from a trusted TLS-terminating proxy |
| `TEMPORAL_HTTP_API_TRUSTED_PROXIES` | — | Comma-separated IP addresses or CIDR ranges for trusted HTTP proxies; validated at HTTP ingress startup |
| `TEMPORAL_HTTP_TLS_ENABLED` | enabled when an HTTP or gRPC TLS certificate pair is configured | Enables HTTPS for the HTTP ingress |
| `TEMPORAL_HTTP_TLS_CERT_FILE` | `TEMPORAL_GRPC_TLS_CERT_FILE` | PEM certificate chain for HTTPS on the HTTP ingress |
| `TEMPORAL_HTTP_TLS_KEY_FILE` | `TEMPORAL_GRPC_TLS_KEY_FILE` | Private key for the HTTP ingress certificate |
| `TEMPORAL_HEALTH_HOST` | `127.0.0.1` | Service readiness HTTP bind host. Set to `0.0.0.0` for container probes |
| `TEMPORAL_HEALTH_PORT` | `7260` | Service readiness HTTP port, with `GET /healthz` |
| `TEMPORAL_MATCHING_HEALTH_HOST` | `TEMPORAL_HEALTH_HOST` | Matching readiness HTTP bind host |
| `TEMPORAL_MATCHING_HEALTH_PORT` | `7261` | Matching readiness HTTP port, with `GET /healthz` |
| `TEMPORAL_METRICS_ENABLED` | `true` | Starts the Prometheus metrics HTTP listener |
| `TEMPORAL_METRICS_HOST` | `127.0.0.1` | Prometheus metrics HTTP bind host |
| `TEMPORAL_METRICS_PORT` | `9090` | Prometheus metrics HTTP port, with `GET /metrics` |
| `TEMPORAL_METRICS_BEARER_TOKEN` | — | Bearer token required for metrics scrapes; required for a non-loopback metrics bind and must contain at least 32 bytes |
| `TEMPORAL_NEXUS_CALLBACK_URL` | `TEMPORAL_CLUSTER_HTTP_ADDRESS`, or the local HTTP listener address | Callback base URL Nexus handlers can reach |
| `TEMPORAL_NEXUS_REQUEST_TIMEOUT_MS` | `10000` | Maximum deadline for Nexus HTTP dispatch and completion callback requests, from 1 to 300000 milliseconds; incoming requests use it across body receipt and service handling, and a shorter `Request-Timeout` header narrows the dispatch deadline |
| `TEMPORAL_NEXUS_RETRY_INITIAL_INTERVAL_MS` | `1000` | Initial delay for retryable Nexus handler requests |
| `TEMPORAL_NEXUS_RETRY_MAX_INTERVAL_MS` | `3600000` | Maximum exponential backoff interval for Nexus handler requests |
| `TEMPORAL_NEXUS_RETRY_POLICY_FILE` | — | JSON file with `initialIntervalMs` and `maximumIntervalMs` settings; changes reload while the server runs |
| `TEMPORAL_NEXUS_CIRCUIT_BREAKER_FAILURE_THRESHOLD` | `5` | Consecutive retryable destination failures before outbound requests are blocked |
| `TEMPORAL_NEXUS_CIRCUIT_BREAKER_OPEN_INTERVAL_MS` | `60000` | Time before the circuit allows one recovery probe |
| `TEMPORAL_NEXUS_CIRCUIT_BREAKER_SETTINGS_FILE` | — | JSON file with `failureThreshold` and `openIntervalMs`; changes reload while the server runs |
| `TEMPORAL_CALLBACK_ALLOWED_ADDRESSES` | — | Default callback host patterns, such as `hooks.example.com,*.internal.example` |
| `TEMPORAL_CALLBACK_ALLOW_INSECURE` | `false` | Allows HTTP for callback hosts from the environment defaults |
| `TEMPORAL_CALLBACK_REQUEST_TIMEOUT_MS` | `10000` | Fallback per-request timeout for workflow, Activity, and standalone Nexus completion callbacks, from 1 to 300000 milliseconds |
| `TEMPORAL_NEXUS_MAX_REQUEST_BYTES` | `10485760` | Maximum inbound Nexus HTTP request body size |
| `TEMPORAL_NEXUS_MAX_RESPONSE_BYTES` | `10485760` | Maximum response body size for Nexus HTTP requests, in bytes (an integer up to 1073741824) |
| `TEMPORAL_MAX_PAYLOAD_BYTES` | `2097152` | Maximum size of one Temporal `Payload.data` field accepted by public Workflow and Operator APIs. The default applies to HTTP requests only; a value set here applies to gRPC as well, where a larger payload fails with `RESOURCE_EXHAUSTED`. The dynamic config limit `limit.blobSize.error` applies either way |
| `TEMPORAL_NEXUS_CALLBACK_ALLOWED_ORIGINS` | — | Comma-separated HTTP(S) origins that may receive Nexus operation callbacks |
| `TEMPORAL_NEXUS_EXTERNAL_ENDPOINT_ALLOWED_ADDRESSES` | Public destinations only | Comma-separated hosts that Nexus external endpoints may reach at private, loopback, link-local, or other non-public addresses, such as `10.0.0.5:8443,nexus.internal:*,[fd00::1]:443`. Public destinations work by default. Each entry names one host exactly, in the callback pattern syntax: `host` matches the scheme's default port, `host:port` that port, and `host:*` any port; a scheme or path is ignored. An entry with a wildcard in its host part is a startup error. Separate from `TEMPORAL_CALLBACK_ALLOWED_ADDRESSES`; see [security.md](security.md#outbound-requests) |
| `TEMPORAL_PERSISTENCE_DRIVER` | Inferred from the URL, otherwise `sqlite` | Selects `sqlite`, `postgres`, `mysql`, or `cassandra` for History and Worker persistence |
| `TEMPORAL_DATABASE` | `./temporal.sqlite` | SQLite workflow persistence file used when the persistence driver is `sqlite` |
| `TEMPORAL_DATABASE_URL` | — | PostgreSQL or MySQL 8.0.17+ connection string for History and Worker persistence; the URL scheme selects the default driver. Cassandra uses `TEMPORAL_CASSANDRA_*` settings |
| `TEMPORAL_CASSANDRA_HISTORY_SHADOW_WRITE` | `false` | Durably projects committed workflow History to Cassandra and serves verified complete History reads from Cassandra alongside PostgreSQL or MySQL mutable state |
| `TEMPORAL_VISIBILITY_DRIVER` | `persistence` | Selects the persistence database, Elasticsearch, or OpenSearch for workflow Visibility queries |
| `TEMPORAL_VISIBILITY_URL` | — | HTTP or HTTPS endpoint for the Elasticsearch or OpenSearch Visibility index |
| `TEMPORAL_VISIBILITY_INDEX` | `temporal-visibility` | Index name used by the external Visibility driver |
| `TEMPORAL_VISIBILITY_USERNAME` | — | Basic-auth username for Elasticsearch or OpenSearch |
| `TEMPORAL_VISIBILITY_PASSWORD` | — | Basic-auth password for Elasticsearch or OpenSearch |
| `TEMPORAL_VISIBILITY_TOKEN` | — | Bearer token for Elasticsearch or OpenSearch |
| `TEMPORAL_VISIBILITY_REQUEST_TIMEOUT_MS` | `10000` | Timeout for each Elasticsearch or OpenSearch request |
| `TEMPORAL_VISIBILITY_MAX_RESPONSE_BYTES` | `67108864` | Maximum Elasticsearch or OpenSearch response body read, configurable from 1 byte to 1 GiB |
| `TEMPORAL_HISTORY_ARCHIVAL_DIRECTORY` | — | Default directory for checksummed workflow-history archives retained beyond namespace retention |
| `TEMPORAL_VISIBILITY_ARCHIVAL_DIRECTORY` | — | Default directory for checksummed archived-workflow visibility records |
| `TEMPORAL_ARCHIVAL_S3_ENDPOINT` | — | Custom S3-compatible endpoint for namespace archival URIs using the `s3` scheme |
| `TEMPORAL_ARCHIVAL_MODULES` | — | Comma-separated modules that register custom archive storage providers in the History and Worker roles |
| `TEMPORAL_HISTORY_PG_POOL_SIZE` | `10` | Maximum PostgreSQL connections in the History persistence pool |
| `TEMPORAL_POSTGRES_STATEMENT_TIMEOUT_MS` | `30000` | Maximum duration of each PostgreSQL statement in milliseconds; use `0` when the database manages query timeouts |
| `TEMPORAL_POSTGRES_CONNECT_TIMEOUT_MS` | `30000` | Maximum time to open one PostgreSQL connection, including login, in milliseconds. Use `0` for unlimited time |
| `TEMPORAL_HISTORY_MYSQL_POOL_SIZE` | `10` | Maximum MySQL connections in the History persistence pool |
| `TEMPORAL_MATCHING_DATABASE` | `${TEMPORAL_DATABASE}.matching` | Dedicated SQLite task-queue store used by the `all` and `matching` roles |
| `TEMPORAL_MATCHING_PERSISTENCE_DRIVER` | Cassandra when the primary driver is `cassandra`; otherwise inferred from the URL, then `sqlite` | Selects `sqlite`, `postgres`, `mysql`, or `cassandra` for Matching task queues |
| `TEMPORAL_MATCHING_DATABASE_URL` | — | PostgreSQL or MySQL 8.0.17+ connection string selected by `TEMPORAL_MATCHING_PERSISTENCE_DRIVER` |
| `TEMPORAL_CASSANDRA_CONTACT_POINTS` | `127.0.0.1` | Comma-separated Cassandra contact points for primary History persistence, History shadow writes, and Matching |
| `TEMPORAL_CASSANDRA_PORT` | `9042` | Cassandra native transport port |
| `TEMPORAL_CASSANDRA_LOCAL_DATACENTER` | `datacenter1` | Local Cassandra datacenter for token-aware routing |
| `TEMPORAL_CASSANDRA_KEYSPACE` | `temporal` | Existing keyspace for Cassandra History, namespace, and Matching tables |
| `TEMPORAL_CASSANDRA_USERNAME` | — | Cassandra authentication username, configured together with the password |
| `TEMPORAL_CASSANDRA_PASSWORD` | — | Cassandra authentication password |
| `TEMPORAL_CASSANDRA_CONNECT_TIMEOUT_MS` | `10000` | Cassandra connection establishment timeout |
| `TEMPORAL_CASSANDRA_REQUEST_TIMEOUT_MS` | `12000` | Cassandra request timeout |
| `TEMPORAL_CASSANDRA_TLS_ENABLED` | Enabled when TLS files are set | Enables certificate-validated Cassandra TLS |
| `TEMPORAL_CASSANDRA_TLS_CA_FILE` | — | CA certificate file used to verify the Cassandra endpoint |
| `TEMPORAL_CASSANDRA_TLS_CERT_FILE` | — | Client certificate for Cassandra mutual TLS |
| `TEMPORAL_CASSANDRA_TLS_KEY_FILE` | — | Private key paired with the Cassandra client certificate |
| `TEMPORAL_MATCHING_MYSQL_POOL_SIZE` | `10` | Connection pool size for a MySQL Matching store |
| `TEMPORAL_MATCHING_PG_POOL_SIZE` | `10` | Maximum PostgreSQL connections in the Matching task-store pool |
| `TEMPORAL_MATCHING_TASK_QUEUE_PARTITIONS` | `4` | Durable Matching partition count applied to task queues, from 1 to 256; use `1` for FIFO-oriented workloads |
| `TEMPORAL_MATCHING_OWNER_HOSTNAME` | Hostname | Host name published in `ListTaskQueuePartitions` partition ownership metadata by each Matching host |
| `TEMPORAL_MATCHING_POLL_RECHECK_MS` | `1000` | Safety recheck interval for idle worker polls, from 100 to 30000 milliseconds |
| `TEMPORAL_MATCHING_POLLER_SCALING_FAIRNESS_BAND` | `0` | Fair-share band for poller scaling hints; `1.2` is a balanced starting point |
| `TEMPORAL_DEFAULT_NAMESPACE` | `default` | Name of the initial namespace |
| `TEMPORAL_NAMESPACE_DELETE_DELAY_MS` | `0` | Time to retain namespace metadata after namespace resources are reclaimed |
| `TEMPORAL_CLUSTER_ADDRESS` | `127.0.0.1:7233` | Address reported for the local cluster |
| `TEMPORAL_CLUSTER_HTTP_ADDRESS` | `http://127.0.0.1:7243`, or `https://127.0.0.1:7243` with HTTP TLS | HTTP address reported for the local cluster |
| `TEMPORAL_CLUSTER_NAME` | `typescript` | Local cluster name used by namespace replication |
| `TEMPORAL_CLUSTER_ID` | `temporal-{cluster name}` | Stable local cluster ID |
| `TEMPORAL_REGION_ID` | — | Region identifier used to match Worker Controller scaling groups that specify `regionIds` |
| `TEMPORAL_VERSION_CHECK_DISABLED` | Unset (enabled) | Set to `1` to disable release recommendations from the Temporal version service |
| `TEMPORAL_HISTORY_SHARD_COUNT` | `512` | Fixed History shard count stored with the History and Matching databases |
| `TEMPORAL_HISTORY_HOST_ID` | Hostname, process ID, and random UUID | Stable owner ID that is unique among active History and Worker processes; a replacement can reuse it after the prior lease is released or expires |
| `TEMPORAL_HISTORY_SHARD_LEASE_MS` | `15000` | Duration of each durable History shard ownership lease; minimum `3000` |
| `TEMPORAL_HISTORY_SHARD_DEBUG` | `false` | Logs History shard lease acquisition, release, and refresh failures when set to `true` |
| `TEMPORAL_HISTORY_READ_CACHE_MAX_BYTES` | `67108864` (64 MiB) | Memory limit, per History service, of the cache of recently read workflow Histories; each read fetches only the events after the cached ones (checking the last cached event is unchanged), and least recently used runs are evicted past the limit. Counts encoded event bytes plus about 300 bytes of object overhead per event; `0` disables the cache, and a negative or non-integer value fails startup |
| `TEMPORAL_CHASM_MODULES` | — | Comma-separated module paths that export `registerChasm(registry)` for component and task registration in the `all` and `worker` roles |
| `TEMPORAL_INITIAL_FAILOVER_VERSION` | `1` | Local cluster's failover version lane |
| `TEMPORAL_FAILOVER_VERSION_INCREMENT` | `1` | Shared failover version increment configured on every cluster |
| `TEMPORAL_MAX_ID_LENGTH` | `1000` | Startup maximum UTF-8 byte length for identifiers and names; values from 1 to 1000 are accepted |
| `TEMPORAL_WORKER_BUILD_ID_SIZE_LIMIT` | `255` | Startup maximum UTF-8 byte length for Worker Build IDs; values from 1 to 255 are accepted |
| `TEMPORAL_WORKFLOW_UPDATE_LIMITS` | Temporal defaults | JSON defaults and per-namespace Workflow Update limits, read at startup |
| `TEMPORAL_REPLICATION_CLUSTER_SECRETS` | — | JSON object mapping each remote cluster name to the HMAC key this cluster shares with it, or to a list of keys with the current key first, such as `{"west":"<key>","south":["<new key>","<old key>"]}`. Each key has at least 32 bytes. The first key signs requests to that cluster and only the listed keys verify requests from it. This setting excludes the shared secret for that cluster. List remote clusters only. A local cluster entry stops startup. See [security.md](security.md#cross-cluster-replication) |
| `TEMPORAL_REPLICATION_SHARED_SECRET` | — | Legacy HMAC secret of at least 32 bytes shared by every cluster; signs and verifies replication only with remote clusters omitted from `TEMPORAL_REPLICATION_CLUSTER_SECRETS`. Kept for backward compatibility |
| `TEMPORAL_REPLICATION_MAX_REQUEST_BYTES` | `67108864` | Maximum inbound replication snapshot size |
| `TEMPORAL_REPLICATION_REQUEST_TIMEOUT_MS` | `300000` | Deadline for sending and receiving each replication snapshot, including upload and receiver application, from 1 to 300000 milliseconds |
| `TEMPORAL_GRPC_TLS_CERT_FILE` | — | PEM certificate chain used by the public and internal gRPC listeners |
| `TEMPORAL_GRPC_TLS_KEY_FILE` | — | Private key for the gRPC listener certificate |
| `TEMPORAL_GRPC_TLS_CA_FILE` | — | PEM trust roots for outbound gRPC channels and client certificate validation |
| `TEMPORAL_GRPC_TLS_CLIENT_CERT_FILE` | — | Client certificate used for mutual TLS on outbound gRPC channels |
| `TEMPORAL_GRPC_TLS_CLIENT_KEY_FILE` | — | Private key paired with the outbound gRPC client certificate |
| `TEMPORAL_GRPC_TLS_REQUIRE_CLIENT_CERT` | `false` | Requires TLS clients to present a certificate trusted by `TEMPORAL_GRPC_TLS_CA_FILE` |
| `TEMPORAL_GRPC_TLS_ENABLED` | `false` | Enables TLS for outbound gRPC channels when connecting to TLS services with system-trusted certificates |
| `TEMPORAL_INTERNAL_TLS_CERT_FILE` | `TEMPORAL_GRPC_TLS_CERT_FILE` | Certificate chain for the internal History, Matching, and Admin listeners |
| `TEMPORAL_INTERNAL_TLS_KEY_FILE` | `TEMPORAL_GRPC_TLS_KEY_FILE` | Private key for the internal listener certificate |
| `TEMPORAL_INTERNAL_TLS_CA_FILE` | `TEMPORAL_GRPC_TLS_CA_FILE` | Trust roots for internal client certificates and internal outbound channels |
| `TEMPORAL_INTERNAL_TLS_CLIENT_CERT_FILE` | `TEMPORAL_GRPC_TLS_CLIENT_CERT_FILE` | Client certificate presented on internal outbound channels |
| `TEMPORAL_INTERNAL_TLS_CLIENT_KEY_FILE` | `TEMPORAL_GRPC_TLS_CLIENT_KEY_FILE` | Private key for the internal client certificate |
| `TEMPORAL_INTERNAL_TLS_REQUIRE_CLIENT_CERT` | On when an internal CA or client allow-list is set | Requires internal callers to present a trusted client certificate |
| `TEMPORAL_INTERNAL_TLS_ENABLED` | On when internal TLS files are set | Uses TLS on internal outbound channels |
| `TEMPORAL_INTERNAL_ALLOWED_CLIENT_NAMES` | — | Comma-separated SAN DNS, SAN URI, or CN values allowed to call internal ports. Required, with mutual TLS, when an internal port binds to a non-loopback address |
| `TEMPORAL_FRONTEND_GRPC_MAX_RECEIVE_MESSAGE_BYTES` | 16 MiB, or the Nexus maximum response size plus 1 MiB if larger | Largest request accepted on the public gRPC port |
| `TEMPORAL_FRONTEND_GRPC_MAX_CONCURRENT_STREAMS` | `1000` | Concurrent streams per client connection on the public gRPC port |
| `TEMPORAL_FRONTEND_GRPC_MAX_CONNECTION_IDLE` | `5m` | Idle time after which the public port closes a client connection |
| `TEMPORAL_FRONTEND_GRPC_MAX_CONNECTION_AGE` | `0` (unlimited) | Maximum age of a public client connection |
| `TEMPORAL_GRPC_KEEPALIVE_TIME` | `60s` | Interval between gRPC keepalive pings |
| `TEMPORAL_GRPC_KEEPALIVE_TIMEOUT` | `20s` | Time to wait for a keepalive acknowledgement |
| `TEMPORAL_REPLICATION_PREVIOUS_SHARED_SECRETS` | — | Comma-separated previous legacy shared secrets still accepted for verification during rotation; requires `TEMPORAL_REPLICATION_SHARED_SECRET` |
| `TEMPORAL_REPLICATION_MAX_CLOCK_SKEW` | `5m` | Allowed difference between a signed replication request's timestamp and local time |
| `TEMPORAL_REPLICATION_MAX_CONCURRENT_REQUESTS` | `4` | Inbound replication requests processed at once; more are rejected |
| `TEMPORAL_REPLICATION_NONCE_CACHE_SIZE` | `200000` | Live replication request nonces retained to reject replays; requests receive HTTP 503 while the cache is full |
| `TEMPORAL_HTTP_API_TRUST_LOOPBACK` | On unless proxy trust or authentication is configured | Treats HTTP requests from loopback peers as local and trusted |
| `TEMPORAL_NEXUS_CALLBACK_MAX_REQUEST_BYTES` | `1MiB` | Largest inbound Nexus completion callback body |
| `TEMPORAL_NEXUS_CALLBACK_MAX_CONCURRENT_REQUESTS` | `64` | Inbound Nexus completion callbacks processed at once; additional requests receive HTTP 503 with a retry hint |
| `TEMPORAL_NEXUS_CALLBACK_RPS_PER_NAMESPACE` | `100` | Inbound Nexus callbacks per second per namespace; `0` disables the limit |
| `TEMPORAL_NEXUS_CALLBACK_BURST_PER_NAMESPACE` | Twice the per-second rate | Burst size for the Nexus callback limit |
| `TEMPORAL_AUTH_MAX_FAILURES_PER_MINUTE` | `60` | Failed authentications allowed per peer host per minute; `0` disables the limit |
| `TEMPORAL_SHUTDOWN_TIMEOUT` | `30s` | Graceful drain deadline; after it expires, clients and stores get up to 5 additional seconds to close before exit code 1 |
| `TEMPORAL_ARCHIVAL_ALLOWED_URIS` | — | Comma-separated archival URI prefixes namespaces may use in addition to the default archival directories; `*` allows any destination |
| `TEMPORAL_LOG_FORMAT` | `text` | `json` writes each log message as one JSON line with `time`, `severity`, `message`, and `error` fields |
| `TEMPORAL_LOG_LEVEL` | `info` | Minimum severity logged: `debug`, `info`, `warning`, or `error` |

By default, the server checks for release recommendations at startup and every 24 hours. Requests to `https://version-info.temporal.io/check` include the server version, operating system, architecture, persistence backend, cluster ID, request timestamp, and distinct client name/version pairs observed since the previous check. The returned recommendations are stored in the persistence database and included in `DescribeCluster.versionInfo`. Set `TEMPORAL_VERSION_CHECK_DISABLED=1` to disable the check.

The gRPC TLS profile applies to the public API, internal Matching and History services, and remote cluster discovery. Configure a server certificate and key to enable TLS listeners; configure a CA file when using a private certificate authority. A client certificate and key enable mutual TLS for service-to-service connections. The History and `all` roles report readiness when the process owns its configured History shards. Matching reports readiness when its queue database is reachable and its initial History snapshot has finished loading. Each gRPC listener exposes `grpc.health.v1.Health` with `Check`, `List`, and `Watch`; service entries track that listener's Temporal RPCs, while API and Matching readiness also reflect their History dependencies.

The HTTP ingress serves REST/JSON routes from Temporal's protobuf HTTP annotations alongside Nexus endpoints and callbacks. The listener uses loopback by default; set `TEMPORAL_HTTP_HOST` to the address used by your deployment when you expose it to other hosts. Remote REST and Nexus endpoint requests use the configured authorization provider and HTTPS. Worker-target Nexus ingress uses the endpoint's configured namespace for `worker` authorization; external-target ingress uses system-scoped `worker` authorization. Set `TEMPORAL_HTTP_TLS_CERT_FILE` and `TEMPORAL_HTTP_TLS_KEY_FILE` for a dedicated HTTP certificate, or use the gRPC certificate pair. For TLS termination at a reverse proxy, enable `TEMPORAL_HTTP_API_TRUST_PROXY`, set `TEMPORAL_HTTP_API_TRUSTED_PROXIES` to the proxy IP addresses or CIDR ranges, and configure the proxy to set `X-Forwarded-For` and `X-Forwarded-Proto`.

REST payloads accept plain JSON values and return JSON shorthand when the payload encoding supports it. Use `application/json+no-payload-shorthand` as the request content type for protobuf payload objects. Add `noPayloadShorthand` to the query string to return protobuf payload objects, and `pretty` for indented responses.

Expected Temporal RPC errors retain their status and message. Unexpected internal failures return a generic message with a `temporal-error-id`; structured server logs record the same ID with the RPC or HTTP operation and exception details. HTTP Nexus responses return the ID in the `temporal-error-id` header and error body, and gRPC responses return it in trailing metadata.

Each process serves Prometheus text metrics at `/metrics` on `127.0.0.1:9090` by default. RPC counters and duration histograms include the gRPC service, method, and status. HTTP API counters and duration histograms include the normalized HTTP method, API method, and response status; the endpoint also reports active calls. It reports process memory and uptime, background processor runs, duration, activity, and last success or error times. Ready background queue depths are refreshed from indexed store counts every 15 seconds. Labels omit namespace, workflow, and peer identifiers to keep series bounded. For a remote scraper, bind to a reachable host and set `TEMPORAL_METRICS_BEARER_TOKEN` to a random value of at least 32 bytes. Place a TLS-terminating proxy in front of a network-facing metrics listener.
