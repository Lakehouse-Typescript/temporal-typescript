# Operations

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md) · [Guide](usage.md)

[Health checks](#health-checks) · [Recover an Activity after a payment succeeds](#recover-an-activity-after-a-payment-succeeds) · [Metrics](#metrics) · [Logs](#logs) · [Shutdown](#shutdown) · [Install the core server and choose optional drivers](#install-the-core-server-and-choose-optional-drivers) · [Upgrades and schema changes](#upgrades-and-schema-changes) · [Backups](#backups) · [Capacity notes](#capacity-notes)

## Health checks

| Endpoint | Default | Meaning |
| --- | --- | --- |
| `GET /healthz` on `TEMPORAL_HEALTH_PORT` | `127.0.0.1:7260` | `200 {"status":"SERVING"}` when the process can serve its role. A History host reports serving once it owns at least one History shard, so a host that just started, or that lost every shard, reports `NOT_SERVING` |
| `GET /healthz` on `TEMPORAL_MATCHING_HEALTH_PORT` | `127.0.0.1:7261` | Matching storage and the History service are ready |
| gRPC `grpc.health.v1.Health/Check` on the API frontend | `127.0.0.1:7233` | Set `service` to `temporal.api.workflowservice.v1.WorkflowService` to check the route to History |

A listener log means the socket is open. In a split deployment, start History first,
then Matching and the other roles. Probe each role at its own address. The API role
uses the gRPC probe. Give liveness checks time for at least one shard lease
(`TEMPORAL_HISTORY_SHARD_LEASE_MS`, default 15 s) during ownership transfers.

### Start a worker during recovery

Copy [wait-for-frontend.mjs](wait-for-frontend.mjs) beside the worker. It calls
`GetSystemInfo` with a deadline and retries transient failures with jitter for up
to one minute. Authentication and configuration errors reach the caller immediately.

```js
import { Connection } from '@temporalio/client';
import { NativeConnection, Worker } from '@temporalio/worker';
import { waitForFrontend } from './wait-for-frontend.mjs';

const address = process.env.TEMPORAL_ADDRESS ?? '127.0.0.1:7233';
await waitForFrontend(Connection, { address });
const connection = await NativeConnection.connect({ address });
try {
  const worker = await Worker.create({
    connection, taskQueue: 'orders', activities: { greet: async name => `Hello ${name}` },
  });
  await worker.run();
} finally {
  await connection.close();
}
```

Keep a running worker alive through a brief outage so the SDK can reconnect.
Use a supervisor with backoff to restart the process if startup or the run loop
exits with an error. A successful probe describes that moment in time.

### Observe a backlog

Follow `temporal_matching_backlog_age_seconds` with
`temporal_background_queue_depth{queue="matching_tasks"}` and
`temporal_background_queue_snapshot_timestamp_seconds`. Age starts at creation
of the oldest eligible task. Future tasks and active leases join the measurement
when they become eligible. An empty queue reports zero. Compare this with the
History host's Matching outbox depth to locate the wait before or after dispatch.

From a checkout, run `BENCH_THROUGHPUT_ONLY=1 npm run bench -- 128 8` for
128 single-activity workflows at concurrency eight. It reports completed workflows
per second and the median and p99 time from the activity completion reply to receipt
of the next workflow task, including polling and transport.

## Recover an Activity after a payment succeeds

A worker can finish a charge and exit before History receives its completion.
The next attempt can then receive the same logical payment. Assign a stable
payment ID when creating the order and pass it to every Activity attempt.
Use that ID as the provider's idempotency key, scoped to the merchant and
operation. Keep the amount and currency consistent across attempts.

Have the provider atomically associate the charge with its receipt and return
that receipt for repeated requests. Keep the key valid through the entire
retry and recovery window. For an uncertain response, look up the existing
payment by key and reconcile its status before issuing another charge.

Run the [payment retry example](../test/activity-timeout-race.test.ts) locally.

```sh
node --import tsx --test --test-name-pattern="payment receipt" test/activity-timeout-race.test.ts
```

The example uses one payment per Workflow and Activity ID pair and an
in-memory provider shared across two attempts. It lets the first attempt
time out after the charge, then verifies one charge and one completed
Activity with the original receipt. A durable provider keeps this guarantee
across process restarts.

## Metrics

Each process serves Prometheus text metrics at `GET /metrics` on `TEMPORAL_METRICS_HOST:TEMPORAL_METRICS_PORT` (default `127.0.0.1:9090`). A non-loopback bind requires `TEMPORAL_METRICS_BEARER_TOKEN`. RPC counters and duration histograms are labelled by gRPC service, method, and status code; HTTP API metrics by route and status. Feature metrics (task queue dispatch, Workflow heartbeat notifications, worker deployment overrides) are described with their features in [dynamic-config.md](dynamic-config.md).

An all-in-one deployment can deliver locally owned task snapshots through the Matching handler in process when its Matching listener and advertised address share a loopback endpoint. The Matching RPC counters and durations include these calls. Local delivery uses the same 10-second deadline as a unary gRPC call. Distributed owners and TLS-enabled deployments use the gRPC transport.

Calls to the History, Matching, and external Visibility stores are timed per store method. History uses `temporal_persistence_latency_seconds{operation}` and `temporal_persistence_errors_total{operation}`; Matching uses `temporal_matching_persistence_latency_seconds{operation}` and `temporal_matching_persistence_errors_total{operation}`; external Visibility uses `temporal_visibility_persistence_latency_seconds{operation}` and `temporal_visibility_persistence_errors_total{operation}`. Each latency metric is a histogram from 0.5 ms to 10 s, and each error metric counts calls that threw or rejected. `operation` is the store method name, such as `appendSignalHistory` or `leaseTaskAndAppendHistory`. Async calls are timed until their promise settles; on SQLite, History call times include waiting behind other store calls, which run one at a time. The latency measurements exclude long-poll waits for History or Matching store changes. External Visibility metrics include the store's startup initialization call.

Background work is reported in two families. `temporal_background_processor_*{processor}` covers each processor's runs: their count by outcome, duration, items attempted, how many are in flight, and when the last run succeeded or failed. `temporal_background_processor_success_age_seconds{processor}` shows the age of the last successful run. `temporal_background_queue_depth{queue}` counts the items ready to process now in each queue. It is refreshed every 15 seconds, and `temporal_background_queue_snapshot_timestamp_seconds` records when the last refresh succeeded. The `queue` label is one of `history_timers`, `schedules`, `batch_operations`, `namespace_deletions`, `replication_outbox`, `matching_task_outbox`, `worker_versioning_projection_outbox`, `visibility_projection_outbox`, `chasm_tasks`, `matching_tasks`, `task_queue_user_data_replication_outbox`, `inbound_task_queue_user_data_replication_outbox`, `cassandra_history_outbox` and `cassandra_history_deletion_outbox`. Each process reports only the queues its backend and roles have. `matching_task_outbox` depth shows how many task changes are waiting for delivery to Matching. `temporal_history_shards_owned` reports the number of shard leases held by the local History process. Lease refresh errors are logged as they start, repeated errors are rate-limited to one per minute, and recovery is logged. On SQLite, PostgreSQL and MySQL, each failed delivery is logged with the task ID, and the row's `last_error` column keeps the latest error.

Idle timer, batch, Matching outbox, and worker versioning polls gradually back off to one second. Local task writes wake the timer and Matching outbox processors, and active processing returns to its usual cadence. Work written by another host is picked up on the next poll.

## Logs

Set `TEMPORAL_LOG_FORMAT=json` in production. Each log message is then one JSON line with `time`, `severity` (`DEBUG`, `INFO`, `WARNING`, `ERROR`), `message`, and, for errors, an `error` object with `name`, `message`, `stack`, and `cause`. Errors and warnings go to stderr, everything else to stdout. `TEMPORAL_LOG_LEVEL` sets the minimum severity.

Every record written while the server handles a gRPC call also carries the call's `rpc` (its full method path) and, when the request names them, `namespace`, `workflowId`, `runId` and `taskQueue` as separate fields, so you can filter one workflow's records without parsing messages. The text format prints messages only.

An unexpected RPC exception returns a generic error to the caller with a `temporal-error-id`, and logs an `ERROR` record with `event: "temporal.unexpected_error"` and the same `errorId`, the RPC operation, and the exception. Search the logs for the ID a client reports. The status is `UNAVAILABLE` ("Persistence is temporarily unavailable"), which SDKs retry, when the store failed in a way that clears on retry: a refused or lost database connection (including node-postgres's code-less \"Connection terminated unexpectedly\" and its connect and query timeouts), a deadlock or serialization failure, a database starting or shutting down, or a lost History shard (`src/persistence/transient-store-errors.ts`); otherwise it is `INTERNAL`.

Background processors (timers, timeouts, child workflows, Nexus, callbacks) log each failed task with its namespace, workflow ID, run ID, and event ID, then continue with the rest of the pass. The failed task is retried when its lease expires, normally after 30 seconds. A task that fails repeatedly appears as repeated log records with the same workflow. Concurrent changes to the same workflow trigger immediate retries for timers, timeouts and child-workflow tasks. Each retry reads the latest state and logs at debug level. After three conflicting retries the processor logs a warning and waits for the lease to expire.

## Shutdown

On `SIGTERM` or `SIGINT` the server:

1. rejects new long polls with `UNAVAILABLE` and answers in-flight task-queue polls with an empty response, so SDK workers poll again elsewhere;
2. stops background processors;
3. drains frontend, HTTP, and History API listeners, then Admin, Matching, and History in dependency order;
4. releases its History shard leases, so another host can take over immediately instead of waiting for the leases to expire;
5. closes database connections and exits with code `0`.

If a step fails, the process exits with code `1`. When `TEMPORAL_SHUTDOWN_TIMEOUT` expires (default 30 s), the server force-stops remaining work, then gives clients and stores up to five additional seconds to close before exiting with code `1`. Set the orchestrator's termination grace period to more than this timeout plus five seconds, with a little margin for scheduling.

<a id="installing-without-cloud-sdks"></a>

## Install the core server and choose optional drivers

For SQLite, PostgreSQL or MySQL, run `npm install --omit=optional` or `npm ci --omit=optional`. This installs the core server and leaves the AWS SDK, Google Cloud SDK and `cassandra-driver` optional.

- Install the matching cloud SDK for `s3://` or `gs://` archival and for AWS or Google Cloud worker compute. If a feature needs an additional package, `MissingOptionalPackageError` names it when you use that feature.
- Install `cassandra-driver` before starting a server with `TEMPORAL_PERSISTENCE_DRIVER=cassandra`, `TEMPORAL_MATCHING_PERSISTENCE_DRIVER=cassandra` or `TEMPORAL_CASSANDRA_HISTORY_SHADOW_WRITE`. Startup stops with the same error if the driver is absent.

`test/optional-cloud-sdks.test.ts` verifies the core installation with every optional package blocked.

## Upgrades and schema changes

The server creates and migrates its schema at startup. The database records applied migrations, so restarts on the current schema skip DDL. For this release, stop every old process first. With PostgreSQL and MySQL, start one new host to finish migration before starting the others. Mixed-version operation is outside the tested configuration.

The scheduled-event lookup index speeds activity and workflow task lookups as histories grow. The first startup also fills missing root workflow and run IDs in SQL visibility records, including archived records. Plan for the index build and visibility backfill when upgrading a large database.

PostgreSQL and MySQL connection pools reconnect as the database returns. History resumes dispatch as shard leases refresh. The default shard lease is 15 seconds, so task delivery can resume after workflow reads become available.

MySQL startup aligns existing History and Matching text columns to `utf8mb4_0900_bin`, matching PostgreSQL's exact string equality and C ordering. New tables use the same collation automatically.

Releases that change a wire format between hosts (for example the replication signature) say so in their notes and need every affected host upgraded together.

For Cassandra, run every History host on the same release when upgrading the Workflow Visibility sort index. The first active or archived Visibility listing for a namespace rebuilds its sort keys with UTF-8 byte ordering and replaces legacy keyword keys so pages use one consistent order.

Matching also adds a FIFO index. For Cassandra, stop the older Matching hosts before starting the first updated host. That host backfills the index from existing tasks, then the remaining hosts can start. Backfill time depends on the number of stored task rows. SQL backends build the corresponding index at startup, so the first start can take longer on a large Matching database.

Removing a custom Search Attribute also clears its active and archived sort-index partitions. Cluster-scoped removals apply across the listed namespaces.

Cassandra deployments that prepare schema outside the server can apply the additive History tables before upgrading. Create `ts_workflow_queries_by_namespace_bucket` and these tables used by Visibility sort-index migrations and cluster Search Attribute replication:

```cql
CREATE TABLE IF NOT EXISTS ts_workflow_visibility_sort_index_locks_by_namespace (
  namespace_id uuid,
  lock_owner text,
  lease_until bigint,
  PRIMARY KEY (namespace_id)
);

CREATE TABLE IF NOT EXISTS ts_cluster_search_attribute_replication_state (
  cluster_id text,
  completed_version bigint,
  scan_version bigint,
  namespace_cursor text,
  PRIMARY KEY ((cluster_id))
);

CREATE TABLE IF NOT EXISTS ts_cluster_search_attribute_replication_leases (
  cluster_id text,
  lock_owner text,
  lease_until bigint,
  PRIMARY KEY ((cluster_id))
);
```

Add the lease-session columns to existing membership tables:

```cql
ALTER TABLE ts_history_hosts ADD IF NOT EXISTS instance_id text;
ALTER TABLE ts_matching_service_hosts ADD IF NOT EXISTS instance_id text;
ALTER TABLE ts_matching_task_pollers ADD IF NOT EXISTS host_instance_id text;
```

This release adds an index over the undelivered rows of each SQL outbox (`matching_task_outbox_pending`, `workflow_visibility_projection_outbox_pending`, `worker_versioning_projection_outbox_pending`). Outbox rows are kept after delivery, and before these indexes every claim scanned all of them, so claims slowed as the server ran (22 ms each on PostgreSQL at 500,000 delivered Matching task rows). The first host to start builds the indexes inside the schema migration, which holds the schema lock and blocks writes to those tables while it runs, so expect that start to take longer on a database with large outboxes. MySQL uses full indexes on the same columns. Claims preserve their order and scan past delivered rows.

When History deletes a task, for example with its workflow, it now writes the task's namespace, task queue, kind and shard into the Matching task outbox along with the deletion. Earlier versions supplied just the task ID. Routing also requires these additional fields. On SQLite, each such row was retried once a minute forever and logged `Matching task delivery … failed … namespaceId is required`. PostgreSQL left those rows unclaimed. The first start of this release marks those rows delivered and sets their `last_error` to `undeliverable: deleted task snapshot written without routing fields…`. Matching drops the corresponding task on its next start attempt once History has deleted it. For a task change that returns `INVALID_ARGUMENT`, Matching ends retries and logs the result once as `Matching rejected task <id> revision <n>; it will not be retried`, and its row keeps the error in `last_error`.

This release changes three things that make a mixed-version window unsafe, so stop every old process before starting new ones:

- **MySQL advisory locks** now use a separate name for each database because `GET_LOCK` names span the server. During a rolling upgrade, old and new processes use independent locks even on the same database.
- **Cassandra Workflow Query outbox rows** use a dedicated row type distinct from Activity pause rows. New processes still drain rows written under the old type.
- **Cassandra Visibility outbox rows** are keyed by workflow as well as revision. New processes still claim rows written the old way.

## Backups

All durable state is in the History database (and the Matching database, which holds task queues). Back up both with the database's own tools: SQLite's online backup API or a file copy while the server is stopped, `pg_dump`, `mysqldump --single-transaction`, or Cassandra snapshots. Restoring a backup restores workflows to the state they had at backup time; tasks dispatched after the backup are dispatched again, which Temporal's at-least-once activity semantics already allow for.

## Capacity notes

- **SQLite** serializes writes in one process. It suits development, tests, and small single-node deployments.
- **MySQL**: the first start on an empty database takes one to three minutes while the schema and its trigger-emulated foreign keys are created.
- **History shard count** is fixed when the database is initialized (`TEMPORAL_HISTORY_SHARD_COUNT`); pick it for the largest cluster you expect to run.
