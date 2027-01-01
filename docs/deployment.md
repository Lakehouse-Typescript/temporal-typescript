# Deployment

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md) · [Guide](usage.md)

How the server roles fit together, how to run them as separate processes, and how to choose persistence, Visibility, and Matching backends. See [architecture.md](architecture.md) for the internals and [operations.md](operations.md) for running it.

## Roles and backends

The `all` role starts the API, internal History gRPC service, durable Matching gRPC service, and background worker together. It stores task queues in a dedicated SQLite, PostgreSQL, MySQL, or Cassandra Matching database and routes worker polls, task inspection, and task-queue user data inspection through Matching. The `api` role is a stateless public gRPC and HTTP ingress that forwards Workflow and Operator RPCs, Nexus requests and callbacks, and signed replication snapshots to the separately deployable `history` role. The `history` role owns workflow state, processes shard-local timers and transfer tasks, serves those RPCs, hosts internal task-start History gRPC, and routes worker polls to Matching. History durably transfers workflow, Workflow Query, Activity, and worker-polled Nexus tasks through a revisioned outbox. The `matching` role persists and leases those tasks from the database selected by `TEMPORAL_MATCHING_PERSISTENCE_DRIVER`. It checks task eligibility with History over internal gRPC and asks History to record the task start and prepare the poll response. The `worker` role processes schedules, batch operations, workflow retention, namespace deletion, replication delivery, and registered CHASM tasks. History and Worker processes also handle due work for the shards they own. CHASM libraries loaded through `TEMPORAL_CHASM_MODULES` provide typed component transitions and pure or side-effect task handlers; task claims use renewable leases and recover after worker restarts. In a split deployment, History and Worker share the database selected by `TEMPORAL_PERSISTENCE_DRIVER`, while Matching can use its dedicated SQLite, PostgreSQL, MySQL, or Cassandra task store. Run History and Worker where the workflow database is available, and point each service target at the corresponding gRPC address. The stateless API can run separately. Bind service addresses to routable interfaces and set targets to their service hostnames when distributing API ingress across containers or hosts:

Synchronize system clocks across History and Matching hosts that share persistence. History shard and host membership leases and Matching host and poller leases use timestamps from each process, so comparable clocks support predictable ownership and recovery.

For Cassandra as the primary persistence driver, set `TEMPORAL_PERSISTENCE_DRIVER=cassandra` on the `all`, `history`, and `worker` roles. The History runtime stores workflow mutable state, durable History, namespaces, Visibility, schedules, and background task data in Cassandra. Matching uses Cassandra automatically in this mode and stores its durable task queues in the same configured keyspace. Configure the same History shard count and Cassandra contact points, datacenter, keyspace, credentials, and TLS settings across the participating roles.

For Cassandra History shadow writes, set `TEMPORAL_CASSANDRA_HISTORY_SHADOW_WRITE=true` on the `all`, `history`, or `worker` role while using PostgreSQL or MySQL for primary persistence. The server initializes the Cassandra History tables and records each committed event batch in a durable relational outbox. A History owner projects the SQL event stream to Cassandra in bounded batches, verifies each batch against SQL, and retries transient failures. Verified complete branches serve History reads from Cassandra while SQL supplies reads during projection. A durable deletion outbox removes branches after SQL retention, namespace deletion, or an explicit force-delete, and retries branch cleanup safely across restarts. Configure Cassandra contact points, datacenter, keyspace, credentials, and TLS with the shared `TEMPORAL_CASSANDRA_*` settings.

Set `TEMPORAL_VISIBILITY_DRIVER=elasticsearch` or `opensearch` on History and Worker to query workflow Visibility from an external search index. Configure the same Visibility URL, index, and credentials on both roles. A transactional outbox feeds workflow, Activity, and Nexus projections to the index, and each new endpoint/index target receives an initial projection of existing workflows. The index updates asynchronously as workflow state changes.

Matching task queues start with four durable partitions. Tasks receive a stable hash partition, and each normal worker poll routes to the partition selected from its poller identity. An idle poll moves up the partition tree; the nearest active ancestor can lease eligible work from descendant partitions while retaining each task's partition fairness state. PostgreSQL and Cassandra Matching hosts register renewable host and poller leases and share a rendezvous-hashed owner directory for each namespace, task queue, and queue type. `ListTaskQueuePartitions` reports the live host name for each partition.

For a multi-host Matching deployment, use the same Matching database and `TEMPORAL_MATCHING_TASK_QUEUE_PARTITIONS` on every Matching host, with a unique `TEMPORAL_MATCHING_HOST_ID` for each active process. A replacement process can reuse its ID after the previous lease is released or expires. Relational drivers share `TEMPORAL_MATCHING_DATABASE_URL`; Cassandra hosts share `TEMPORAL_CASSANDRA_CONTACT_POINTS`, `TEMPORAL_CASSANDRA_LOCAL_DATACENTER`, and `TEMPORAL_CASSANDRA_KEYSPACE`. Set `TEMPORAL_MATCHING_SERVICE_ADVERTISE_ADDRESS` to each host's routable gRPC address, and configure `TEMPORAL_MATCHING_TARGETS` on History with comma-separated Matching endpoints for owner discovery and failover. `TEMPORAL_MATCHING_HOST_LEASE_MS` controls host membership leases, while each active poller renews its partition lease and releases it when the poll finishes. SQLite provides a local partition directory for a single-process deployment.

Matching wakes idle polls when a task queue changes. SQLite wakes polls in-process, while PostgreSQL and Cassandra distribute queue updates across Matching instances. `TEMPORAL_MATCHING_POLL_RECHECK_MS` controls the safety recheck interval, while worker shutdown and cancelled polls wake immediately.

Enable `TEMPORAL_ENABLE_TEST_SERVICE=true` on the `all` role, or on both `api` and `history` roles in a split deployment, to expose the six test-only clock and time-skipping RPCs. New workflows then auto-skip timers while the workflow is idle. The test clock starts locked, and History and Worker share its persisted lock state through the workflow database. PostgreSQL clock state and registered sleeps persist across process restarts; set `TEMPORAL_TEST_SERVICE_RESET_ON_START=true` on one `all` or `history` process when starting a fresh test clock. Re-enabling a previously disabled clock starts it at the current time. SQLite `all` and `history` roles initialize a fresh clock at startup.

API terminal:

```sh
TEMPORAL_SERVICE_ROLE=api npm run dev
```

Matching terminal:

```sh
TEMPORAL_SERVICE_ROLE=matching npm run dev
```

History terminal:

```sh
TEMPORAL_SERVICE_ROLE=history npm run dev
```

Worker terminal:

```sh
TEMPORAL_SERVICE_ROLE=worker npm run dev
```

Workflow Update limits default to 10 in-flight Updates, 20 MiB of in-flight Update payloads, and 2,000 total Updates per run. Continue-As-New is suggested at 90% of the total limit. Set a numeric limit or the suggestion threshold to `0` to disable it. The JSON setting accepts shared defaults and namespace-specific overrides:

```json
{
  "defaults": {
    "maxInFlightUpdates": 10,
    "maxInFlightUpdatePayloads": 20971520,
    "maxTotalUpdates": 2000,
    "maxTotalUpdatesSuggestContinueAsNewThreshold": 0.9
  },
  "namespaces": {
    "payments": { "maxInFlightUpdates": 25, "maxTotalUpdates": 5000 }
  }
}
```

The HTTP listener serves the protobuf REST/JSON API, registered Nexus endpoints at `/nexus/endpoints/{endpoint-id}/services/{service}/{operation}`, and workflow, Activity, and Nexus completion callbacks. REST routes follow the API's annotated paths, including `/api/v1` bindings. Worker targets dispatch durable Nexus tasks to the endpoint's namespace and task queue. External targets proxy the request to their configured HTTP(S) URL prefix. Both targets support synchronous responses, async operation tokens, and cancellation at `/cancel`.

The gRPC API also provides standalone Nexus operation executions with caller operation IDs, request idempotency, run reuse policies, start and close polling, visibility queries, cancellation, and termination.

Each start request carries a link to the event that scheduled the operation (`links` for a worker, the `Nexus-Link` header for an external endpoint), and the links a handler returns are recorded on the operation's started or completed event. A workflow that completes an operation through a callback links to itself the same way. Links use the format of Temporal's server and SDKs. The operation continues past malformed links and records the readable ones.

Nexus handler retries use exponential backoff with a one-second initial interval and a one-hour maximum interval. Set `TEMPORAL_NEXUS_RETRY_INITIAL_INTERVAL_MS` and `TEMPORAL_NEXUS_RETRY_MAX_INTERVAL_MS` for startup values. To change the policy while the server is running, set `TEMPORAL_NEXUS_RETRY_POLICY_FILE` to a JSON file containing `initialIntervalMs` and `maximumIntervalMs`; History processes validate and reload updates within one second. Use the same policy file on every History host.

Outbound Nexus requests and HTTP callbacks use a circuit breaker per source Namespace and destination. Five consecutive retryable failures open the circuit for 60 seconds; one request probes recovery, and a successful probe closes the circuit. Pending Nexus operations and callback deliveries expose their blocked state while waiting. Set `TEMPORAL_NEXUS_CIRCUIT_BREAKER_FAILURE_THRESHOLD` and `TEMPORAL_NEXUS_CIRCUIT_BREAKER_OPEN_INTERVAL_MS` at startup, or point `TEMPORAL_NEXUS_CIRCUIT_BREAKER_SETTINGS_FILE` to JSON with `failureThreshold` and `openIntervalMs` to reload settings while the server runs. The Prometheus endpoint reports blocked outbound work as `temporal_outbound_circuit_breaker_blocked_total`.

The internal AdminService listens on `TEMPORAL_ADMIN_ADDRESS` and provides cluster metadata through `ListClusters`, remote-cluster management through `AddOrUpdateRemoteCluster` and `RemoveRemoteCluster`, verified remote namespace inspection through `GetRemoteClusterNamespace`, persisted shard owner and range details through `GetShard`, local history host and shard diagnostics through `DescribeHistoryHost` and `DeepHealthCheck`, paginated persisted transfer, timer, and outbound work through `ListHistoryTasks` and targeted pending-task removal through `RemoveTask`, priority-filtered task queue inspection through `GetTaskQueueTasks`, unversioned and selected build-ID pollers and normal partition backlog details through `DescribeTaskQueuePartition`, sticky workflow queue pollers and backlog details, and unversioned worker-command queue backlog, rates, and recent pollers through the same RPC, namespace metadata and restore details through `GetNamespace`, search attribute lookup and management through `GetSearchAttributes`, `AddSearchAttributes`, and `RemoveSearchAttributes`, workflow state and pending work through `DescribeMutableState`, forced workflow and archived-history deletion through `DeleteWorkflowExecution`, plus paginated raw workflow history through both the legacy and V2 Temporal RPCs. Its default loopback address keeps operational history access on the local host. A network-facing address uses the configured gRPC mutual TLS certificate and trusted client roots.

Global namespaces use active/passive ownership and replicate namespace metadata, workflow histories, task state, activity recovery state, workflow time-skipping state, Workflow Rule application markers, and CHASM execution state through a durable outbox in the History database. Cassandra reconstructs each replicated workflow's time-skipping index from its History events. CHASM snapshots include component nodes, queued state-machine tasks, current-run selection, visibility data, and update request history. Namespace snapshots also carry schedules, batch operations, custom search-attribute definitions, workflow rules, worker deployments and versions, task-queue configuration, and worker versioning configuration. Per-peer snapshot sequences keep sidecar-only workflow updates ordered, while passive clusters fence namespace writes and resume queued task leases when promoted. Configure every peer with `AddOrUpdateRemoteCluster`, a gRPC frontend address, an optional separate AdminService address, an HTTP(S) frontend address, and enabled connections and replication. The AdminService address defaults to the gRPC frontend address; for peers with a separate listener, set it to the reachable `TEMPORAL_ADMIN_ADDRESS` and configure mutual TLS. Give each pair of clusters its own replication key: set `TEMPORAL_REPLICATION_CLUSTER_SECRETS` on both clusters of a pair to the same key under the other cluster's name, so that a cluster can only sign as itself (see [configuration.md](configuration.md) for the format and key rotation). `TEMPORAL_REPLICATION_SHARED_SECRET`, one secret for every cluster, still works for peers without their own key but lets any cluster impersonate another. Every cluster uses the same failover version increment, with a unique initial failover version lane. Register a global namespace with its active cluster and the full cluster list, including the local cluster. Signed snapshots travel over HTTPS outside loopback, and a failover update is accepted after earlier snapshots have been acknowledged by the configured peers.

Worker-target calls can provide a `callback` URL query parameter. Set `TEMPORAL_NEXUS_CALLBACK_ALLOWED_ORIGINS` to the comma-separated origins that receive those callbacks, including the origin in `TEMPORAL_NEXUS_CALLBACK_URL` when handlers return through the local Temporal ingress. The service records completions durably and relays them to the configured origins, forwarding `Nexus-Callback-*` request headers with the prefix removed. The default `TEMPORAL_NEXUS_CALLBACK_URL` follows `TEMPORAL_CLUSTER_HTTP_ADDRESS`, including its HTTPS scheme when configured. In split deployments, point this setting at the API HTTP ingress reachable by Nexus handlers.

Workflows accept Nexus HTTP completion callbacks by default, and `workflow.enabledCallbackKinds` can enable `NexusHandler` callbacks per Namespace. Standalone Activity callbacks are enabled per Namespace with `activity.enableCallbacks`; `activity.enabledCallbackKinds` selects the allowed callback kinds. Standalone Nexus callback kinds use `nexusoperation.enabledCallbackKinds` per Namespace. `NexusHandler` callbacks can receive completions from Workflows, Workflow Updates, standalone Activities, and standalone Nexus operations; deliveries use durable Nexus tasks on the configured task queue and retry after transient handler failures. Running workflows can attach additional callbacks through `UpdateWorkflowExecutionOptions`; REST requests set `workflowExecutionOptions.completionCallbacks` and include `completionCallbacks` in `updateMask.paths`. The callback processor persists each delivery, sends HTTP results with Nexus operation headers, treats any 2xx response as an acknowledgment, retries transient failures with exponential backoff, and reports registration and delivery state from the corresponding describe RPC. Configure `callback.allowedAddresses` per Namespace, or set `TEMPORAL_CALLBACK_ALLOWED_ADDRESSES` for environment defaults; external callback requests use HTTPS by default, and Temporal internal callback addresses are handled directly.

## Building

Build and run the compiled service with:

```sh
npm run build
npm start
```
