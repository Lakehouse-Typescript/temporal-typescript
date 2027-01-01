# Dynamic configuration and feature behavior

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md) · [Guide](usage.md)

Namespace-scoped and global settings read from the YAML file named by `TEMPORAL_DYNAMIC_CONFIG_FILE_PATH`, with the behavior each one controls.

`system.enableCrossNamespaceCommands` enables child workflow starts, external signals, and external cancellation across Namespaces. It defaults to false. Global Namespaces must share a single replication cluster with the source Namespace for these commands.

```yaml
system.enableCrossNamespaceCommands:
  - value: true
```

Payload and Memo limits are scoped by Namespace. `limit.blobSize.warn` defaults to 512 KiB and `limit.blobSize.error` defaults to 2 MiB. Blob settings apply to Workflow inputs and Signals; Activity results, cancellation and heartbeat details, and worker-reported failures; Query inputs and results; Schedule payloads; payloads in Workflow Task commands; and Nexus StartOperation inputs dispatched to worker targets and successful completion results. Failure records preserve original context in a UTF-8-safe truncated cause when needed, and Query responses use a failed-query result for answers above the configured limit. `limit.memoSize.warn` defaults to 2 KiB and `limit.memoSize.error` defaults to 2 MiB; Memo settings cover Workflow starts, Child Workflow starts, Continue-As-New, and Memo updates. `history.maximumSignalsPerExecution` defaults to 10,000 Signals per run; set it to 0 for an unlimited count. Buffered Signals count toward the quota as they are accepted.

Configure limits for a Namespace:

```yaml
limit.blobSize.warn:
  - value: 524288
    constraints:
      namespace: payments
limit.blobSize.error:
  - value: 2097152
    constraints:
      namespace: payments
limit.memoSize.warn:
  - value: 2048
    constraints:
      namespace: payments
limit.memoSize.error:
  - value: 2097152
    constraints:
      namespace: payments
history.maximumSignalsPerExecution:
  - value: 10000
    constraints:
      namespace: payments
```

Worker Deployment Version reactivation signals use the process-wide `history.enableVersionReactivationSignals` dynamic setting, which defaults to true and updates when the dynamic configuration file changes. The existing `TEMPORAL_ENABLE_VERSION_REACTIVATION_SIGNALS` environment variable supplies the startup default when the dynamic setting is omitted. Configure a global value without namespace constraints:

```yaml
history.enableVersionReactivationSignals:
  - value: true
```

Worker Deployment Version drainage checks use the namespace-scoped `matching.wv.VersionDrainageStatusVisibilityGracePeriod` and `matching.wv.VersionDrainageStatusRefreshInterval` dynamic settings. Both default to three minutes and accept Temporal duration strings such as `3m`:

```yaml
matching.wv.VersionDrainageStatusVisibilityGracePeriod:
  - value: 3m
    constraints:
      namespace: production
matching.wv.VersionDrainageStatusRefreshInterval:
  - value: 3m
    constraints:
      namespace: production
```

Worker Deployment task routing caches resolved Current and Ramping versions per namespace and task queue. Local routing changes clear that namespace’s cache immediately, while poller membership refreshes within the configured cache TTL. The cache defaults to a one-second TTL and 10,000 entries. Configure both global settings without namespace constraints:

```yaml
history.routingInfoCacheTTL:
  - value: 1s
history.routingInfoCacheMaxSize:
  - value: 10000
```

Activity cancellation worker commands use the namespace-scoped `system.enableCancelActivityWorkerCommand` dynamic setting, which defaults to false. When enabled, the service sends best-effort commands for started Activities with worker-control queues when their Workflow closes, and for workflow-initiated Activity cancellation requests:

```yaml
system.enableCancelActivityWorkerCommand:
  - value: true
    constraints:
      namespace: payments
```

Workflow workers can send large Workflow Task completions in command pages by setting `TEMPORAL_ENABLE_WORKFLOW_TASK_COMPLETION_PAGINATION=true` on History processes. `TEMPORAL_WORKFLOW_TASK_COMPLETION_PAGINATION_CONFIG` accepts `defaults` and `namespaces` objects with `enabled`, `workflowSizeLimitBytes`, and `namespaceRatio` values; namespace entries override the environment defaults. For example, enable pagination and raise the per-workflow buffer limit for selected namespaces:

```json
{
  "namespaces": {
    "payments": { "enabled": true, "workflowSizeLimitBytes": 67108864 },
    "analytics": { "enabled": true }
  }
}
```

Workers can keep a Workflow Task alive during long local work by completing it with `forceCreateNewWorkflowTask`. The service retains the first heartbeat schedule time and, when a later heartbeat arrives after the configured interval, clears stickiness and schedules a fresh task on the normal queue. The interval defaults to 30 minutes and can be set at startup with `TEMPORAL_WORKFLOW_TASK_HEARTBEAT_TIMEOUT`, in the JSON pagination configuration as `workflowTaskHeartbeatTimeoutMs`, or dynamically with `history.workflowTaskHeartbeatTimeout` and namespace constraints.

After three failed or timed-out Workflow Task attempts, the service adds a jittered exponential interval to the task's start-to-close timeout. The global `history.workflowTaskRetryMaxInterval` setting caps the interval at 10 minutes by default. A value of `0` leaves the interval uncapped.

Workers can opt into Workflow Heartbeat Notifications by advertising `supportsWorkflowHeartbeatNotification` and providing a worker control task queue when they poll or request an eager Workflow start. For a running Workflow Task, the service sends one best-effort notification when its first buffered signal, cancellation, timer, Activity or child-workflow result, Nexus result, or admitted Workflow Update arrives. Rollout is stable per Namespace and Workflow ID and defaults to 0 percent. Configure the Namespace rollout and dispatch timeout dynamically; the timeout defaults to 1.5 seconds:

```yaml
history.workflowHeartbeatNotificationRolloutPercent:
  - value: 10
    constraints:
      namespace: payments
history.workflowHeartbeatNotificationDispatchTimeout:
  - value: 1500ms
    constraints:
      namespace: payments
```

Prometheus exposes `temporal_workflow_heartbeat_notification_buffered_input_total` and `temporal_workflow_heartbeat_notification_estimated_first_buffered_input_total` by Namespace and event type, plus notification attempt results and dispatch latency through `temporal_workflow_heartbeat_notification_results_total` and `temporal_workflow_heartbeat_notification_dispatch_latency_seconds`.

Workers can report activity task bindings through versioned `RecordWorkerHeartbeat` requests. The service applies each request once, persists the group's current bindings before returning an acknowledgment token, and advertises `automaticActivityRescheduling` through `DescribeNamespace`. An expired worker-group lease starts a fresh group run while the previous run's bound attempts are retried using their existing Activity retry policies. The default lease is 30 seconds; `matching.workerHeartbeatLeaseTimeout` sets a namespace default, and a positive request-level `heartbeatTimeout` overrides it. Unset or zero request timeouts inherit the namespace value. Set `history.enableAutomaticActivityRescheduling` to control the capability per namespace.

For live configuration, set `TEMPORAL_DYNAMIC_CONFIG_FILE_PATH` to a Temporal-format YAML file. The service loads it at startup and checks it every 60 seconds by default; `TEMPORAL_DYNAMIC_CONFIG_POLL_INTERVAL_MS` sets a polling interval of at least 5 seconds. Pagination uses `history.enableWorkflowTaskCompletionPagination`, `history.workflowTaskCompletionBufferSizeLimit`, `history.workflowTaskCompletionBufferNamespaceRatio`, and `history.workflowTaskCompletionBufferTotalSizeLimit`. The first three accept namespace constraints; the total size limit is process-wide. `history.workflowTaskHeartbeatTimeout` defaults to 30 minutes and accepts namespace constraints. `history.historyMaxAutoResetPoints` retains up to 20 recent auto-reset points per Workflow by default and accepts namespace constraints; the retained points also drive the `BinaryChecksums` search attribute. Search Attribute writes enforce `frontend.searchAttributesNumberOfKeysLimit` (default 100), `frontend.searchAttributesSizeOfValueLimit` (default 2 KiB per value), and `frontend.searchAttributesTotalSizeLimit` (default 40 KiB for the encoded message), each with namespace constraints. Worker reachability uses process-wide `limit.reachabilityQueryBuildIds` (default 5) and `limit.reachabilityTaskQueueScan` (default 20). Batch Operations use namespace-scoped `worker.batcherRPS` and `worker.batcherConcurrency`; they default to 50 operations per second and five concurrent operations per job. Batch starts also enforce `frontend.MaxConcurrentBatchOperationPerNamespace` (default 1 running job) and `frontend.MaxExecutionCountBatchOperationPerNamespace` (default 1000 targets); Admin Batch operations use global `frontend.MaxConcurrentAdminBatchOperation` (default 10 running jobs). Standalone Activity APIs use `activity.enableStandalone` (default true), and non-zero start delays use `activity.startDelayEnabled` (default true). Standalone Activity callbacks use `activity.enableCallbacks` (default false) and `activity.enabledCallbackKinds` (default `[nexus]`). Workflow callback kinds use `workflow.enabledCallbackKinds` (default `[nexus]`). Standalone Activity pause, unpause, reset, and option updates use `history.enableStandaloneActivityOperatorCommands` (default false); batch cancel, terminate, and delete actions use `frontend.enableBatchOperationsForStandaloneActivities` (default false). Standalone Nexus APIs use `history.enableChasm` and `nexusoperation.enableStandalone` (both default true); callback kinds are configured per Namespace through `nexusoperation.enabledCallbackKinds`, which accepts `nexus` and `nexusHandler` and defaults to an empty list. For example, setting `value: [nexusHandler]` for a Namespace enables NexusHandler callbacks and advertises that capability to clients. Batch cancel, terminate, and delete actions also require `frontend.enableBatchOperationsForStandaloneNexusOperations` (default false). A positive request rate is capped by `worker.batcherRPS`, while 0 uses the configured value. `system.numConsecutiveWorkflowTaskProblemsToTriggerSearchAttribute` controls when a workflow receives the `TemporalReportedProblems` search attribute; it defaults to 5 consecutive Workflow Task failures or timeouts, accepts namespace constraints, and can be set to 0 to disable reporting. A successful Workflow Task clears the attribute when reporting is enabled. A valid file update takes effect on the next request, and a paginated completion already in progress can finish while enablement changes.

Callback validation limits are configurable per Namespace: `callback.maxPerExecution` (default 2,000), `frontend.callbackURLMaxLength` (1,000 bytes), `frontend.callbackHeaderMaxLength` (8 KiB), `callback.nexusHandler.sourceContext.maxSize` (1 MiB), `nexusoperation.limit.service.name.length` (1,000 bytes), and `nexusoperation.limit.operation.name.length` (1,000 bytes).

Workflow and standalone execution requests that accept Temporal Links use the namespace-scoped `frontend.maxlinksPerRequest` limit (default 10) and `frontend.linkMaxSize` limit (default 4,000 protobuf bytes). Direct links and links embedded in completion callbacks share the request limit.

Callback destinations can be configured per Namespace with `callback.allowedAddresses` host patterns. A host rule matches the scheme's default port, `host:port` matches that port, and `host:*` matches any port. `Pattern` supports `*` wildcards, and `AllowInsecure` allows HTTP for a matching rule. Environment callback settings provide the defaults for namespaces without an address-rule override. Temporal's reserved internal addresses, `temporal://system` and `temporal://internal`, are accepted for direct internal delivery.

```yaml
callback.allowedAddresses:
  - value:
      - Pattern: "hooks.example.com"
        AllowInsecure: false
    constraints:
      namespace: payments
```

Callback HTTP timeouts can be configured per Namespace and destination with `callback.request.timeout`. The destination is the callback host and effective port, so `hooks.example.com:443` matches an HTTPS callback on the default port. A host-only value matches the scheme's default port. The effective timeout is capped at 5 minutes. `TEMPORAL_CALLBACK_REQUEST_TIMEOUT_MS` supplies the default for destinations outside the matching rules. Callback retry intervals are global: `callback.retryPolicy.initialInterval` defaults to 1s and `callback.retryPolicy.maxInterval` defaults to 1h.

```yaml
callback.request.timeout:
  - value: 15s
    constraints:
      namespace: payments
      destination: hooks.example.com:443

callback.retryPolicy.initialInterval:
  - value: 1s

callback.retryPolicy.maxInterval:
  - value: 1h
```

Business ID reuse limiting controls new execution creation per `(namespace, businessID, archetype)` on each History host. Set namespace-scoped `history.businessIDReuseRate` to a positive requests-per-second value; it defaults to 0. `history.businessIDReuseBurstRatio` defaults to 1.0 and sets burst capacity to `max(1, floor(rate × ratio))`. The per-host limiter cache defaults to 10,000 entries with a 60-second TTL; `history.businessIDReuseLimiterCacheSize` and `history.businessIDReuseLimiterCacheTTL` are global settings read at startup. For example, allow two starts per second for the `payments` namespace:

```yaml
history.businessIDReuseRate:
  - value: 2
    constraints:
      namespace: payments
history.businessIDReuseBurstRatio:
  - value: 1.0
    constraints:
      namespace: payments
```

Workflow ID reuse timing can be enabled per namespace with `history.enableWorkflowIdReuseStartTimeValidation` (default `false`). It checks that the previous Workflow start is older than `history.workflowIdReuseMinimalInterval`, which defaults to one second. For example, enable a ten-second interval for `payments`:

```yaml
history.enableWorkflowIdReuseStartTimeValidation:
  - value: true
    constraints:
      namespace: payments
history.workflowIdReuseMinimalInterval:
  - value: 10s
    constraints:
      namespace: payments
```

Schedule matching is compute-bounded to keep schedule operations responsive for dense calendar and exclusion rules. The process-wide `scheduler.specMaxIterations` setting defaults to 100,000 and accepts values from 1 through 1,000,000. When a spec reaches its configured limit, matching requests return `RESOURCE_EXHAUSTED`, and background processing records the schedule error and parks automatic actions until the schedule is updated. Configure the global limit without namespace constraints:

```yaml
scheduler.specMaxIterations:
  - value: 100000
```

Public gRPC and REST requests share Frontend limits. `frontend.rps` defaults to 2400 requests per process, and `frontend.globalRPS` defaults to 0. Set `frontend.globalRPS` above 0 to distribute one host-level request quota across active Frontend instances; it takes precedence over `frontend.rps` while membership is available, and each process gets a two-times burst based on its effective quota. `frontend.namespaceRPS` defaults to 2400 requests per Namespace per process, and `frontend.namespaceBurstRatio` defaults to 2. Set `frontend.globalNamespaceRPS` above 0 to distribute a Namespace's request quota across active Frontend instances; this takes precedence over `frontend.namespaceRPS`, and the same burst ratio applies. Its default of 0 uses the per-instance namespace quota. Computed burst capacities stay within JavaScript's exact integer range so token accounting remains precise for every accepted setting.

`frontend.namespaceCount` defaults to 1200 concurrent long-running requests per Namespace and API method. It covers task polls, Workflow Queries and Updates, multi-operation requests, Activity and Nexus operation polls, Nexus endpoint dispatches, and long polls for Workflow History and Activity or Nexus operation descriptions. Set `frontend.globalNamespaceCount` above 0 to divide a Namespace's concurrent long-running request limit for each API method across active Frontend instances; fractional per-instance shares round up to a whole request slot, so the effective cluster limit can be higher by up to one slot for each active Frontend after the first. This takes precedence over `frontend.namespaceCount`. Its default of 0 uses the per-instance concurrency limit. Internal per-Namespace queues (`temporal-sys-per-ns-*` and `temporal-sys-worker-controller-per-ns-tq`) use a dedicated poll budget: `frontend.internalPerNSNamespaceCount` defaults to 1200 requests per Namespace, API method, and Frontend, while `frontend.globalInternalPerNSNamespaceCount` defaults to 0 and divides that budget across active Frontend instances when set, using the same whole-slot rounding. Authenticated server-created workers use this budget when their authorization claims set `principalType: 'temporal'`; auth-disabled local deployments identify these polls by their reserved queue names. Sticky polls use their normal task queue name for classification. Visibility APIs use `frontend.namespaceRPS.visibility` (default 10 per Namespace and Frontend) with a burst ratio of 1; `frontend.globalNamespaceRPS.visibility` defaults to 0 and distributes a configured Namespace quota across active Frontend instances. Namespace replication-inducing APIs use `frontend.rps.namespaceReplicationInducingAPIs` (default 20 per Frontend), `frontend.namespaceRPS.namespaceReplicationInducingAPIs` (default 1 per Namespace and Frontend), and `frontend.globalNamespaceRPS.namespaceReplicationInducingAPIs` (default 10 per Namespace across Frontend instances); their namespace burst ratio defaults to 10. Worker Deployment reads use a shared per-Namespace global quota: `frontend.globalNamespaceWorkerDeploymentReadRPS` defaults to 50 requests per second, divided across active Frontend instances, with a burst ratio of 10. Global settings accept defaults, and namespace-scoped settings also accept Namespace constraints in the dynamic configuration file; completed calls release their concurrency slots. Throttled calls return `RESOURCE_EXHAUSTED` with a `ResourceExhaustedFailure` detail carrying the Temporal RPS or concurrent-limit cause and system or Namespace scope.

Frontend membership leases refresh the host counts used for global quotas. Per-instance quotas apply until a current membership count is available.

Frontend API admission uses ordered priorities for system, workflow, visibility, and namespace-replication calls, preserving capacity for workflow starts, signals, and task completions during bursts. `system.operatorRPSRatio` (default 0.2) configures the reserved highest-priority share, and long-poll History and Activity reads use the lowest execution priority. `system.pollWaitForNamespaceRateLimitToken` defaults to false; enable it per Namespace to let Workflow, Activity, and Nexus task polls wait for Namespace quota tokens while preserving the caller's deadline buffer.

Workflow Rules APIs use `frontend.workflowRulesAPIsEnabled` (default false), with `frontend.maxWorkflowRulesPerNamespace` limiting each Namespace to 10 rules by default. Expired rules stop appearing in reads at expiration, and their IDs are reusable as soon as their expiration passes, subject to the Namespace limit; expired rows are also reclaimed when space is needed. A Workflow Rule `forceScan` applies the rule to matching open workflows through a paginated batch job, while the rule also applies to matching newly started workflows. Workflow pause uses `frontend.WorkflowPauseEnabled` (default false), workflow time skipping uses `system.workflowTimeSkippingEnabled` (default false), and schedule time skipping uses `system.chasmSchedulerTimeSkippingEnabled` (default false). `system.workflowTimeSkippingMaxSessionSkipCount` sets the default session limit to 100 skips and accepts Namespace constraints. Worker Deployment APIs manage versioning and routing. Existing Workflow progress uses `frontend.workerVersioningWorkflowAPIs` (default true) with Namespace constraints. Worker Controller Instances use `workercontroller.enabled` (default false) and `workercontroller.maxInstances` (default 100) with Namespace constraints. `workercontroller.compute_providers.enabled` lists the registered providers available to each Namespace, and `workercontroller.scaling_algorithms.enabled` lists the active scaling algorithms; add each desired type explicitly. AWS compute providers use a configured `role` (required by default) and the server-assigned namespace ID as the AWS ExternalId. Each provider validates that the role trust policy requires that ExternalId. Configure the role trust policy to require `aws:ExternalId` to equal that namespace ID. Set the optional legacy `role_external_id` field to the namespace ID, or omit it and let the server supply the value. `workercontroller.compute_providers.aws.require_role_and_external_id` controls whether a role is required (default true). AgentCore uses `endpoint_arn` and `role` to target a named Runtime endpoint. ECS uses `cluster`, `service`, and `region` when the cluster is provided by name. Google Cloud Run Worker Pools use `project`, `region`, and `worker_pool`, with optional `service_account` impersonation and `delegates`. The `rate-based` scaler controls worker-set size with `min_count`, `max_count`, `initial_count`, `metrics_poll_interval_ms`, EWMA arrival and capacity estimates, backlog drain targets, utilization headroom, scale-up steps, and scale-up and scale-down cooldowns. Eager Workflow starts use `system.enableEagerWorkflowStart` (default true), and eager Activity delivery uses `system.enableActivityEagerExecution` (default true); both accept Namespace constraints to control whether eligible first tasks or Activity tasks return inline.

Workflow Rule `ActivityState` predicates accept readable values such as `Started` and the corresponding `PENDING_ACTIVITY_STATE_STARTED` enum name.

Worker Versioning limits use `limit.workerBuildIdSize` (255 bytes), `limit.versionCompatibleSetLimitPerQueue` (10), `limit.versionBuildIdLimitPerQueue` (100), `limit.taskQueuesPerBuildId` (20), `limit.wv.AssignmentRuleLimitPerQueue` (100), `limit.wv.RedirectRuleLimitPerQueue` (500), and `limit.wv.RedirectRuleMaxUpstreamBuildIDsPerQueue` (50). Build ID size is global and uses the lower of `limit.workerBuildIdSize` and the startup maximum `TEMPORAL_WORKER_BUILD_ID_SIZE_LIMIT`; the remaining limits accept Namespace constraints. The task queue cap counts newly added versioning data mappings, and poller observations remain available to reachability queries.

When the Test Service is enabled, automatic time skipping advances to queued CHASM task deadlines and resumes component task dispatch, including retry backoff, alongside Workflow and schedule timers.

Workflow history uses namespace-scoped Temporal limits by default: size warnings at 10 MiB, termination above 50 MiB, and Continue-As-New suggestions at 4 MiB; event-count warnings at 10,240 events, termination above 51,200 events, and suggestions at 4,096 events. The active history transaction commits the termination event before the RPC returns the matching `INVALID_ARGUMENT` error. Workflow Task Started events include the current history size and every applicable Continue-As-New reason, including the existing update-count reason. Configure these values through `limit.historySize.warn`, `limit.historySize.error`, `limit.historySize.suggestContinueAsNew`, `limit.historyCount.warn`, `limit.historyCount.error`, and `limit.historyCount.suggestContinueAsNew` in the dynamic configuration file. Each setting accepts namespace constraints:

```yaml
limit.historySize.warn:
  - value: 10485760
    constraints:
      namespace: payments
limit.historySize.error:
  - value: 52428800
    constraints:
      namespace: payments
limit.historySize.suggestContinueAsNew:
  - value: 4194304
    constraints:
      namespace: payments
limit.historyCount.warn:
  - value: 10240
    constraints:
      namespace: payments
limit.historyCount.error:
  - value: 51200
    constraints:
      namespace: payments
limit.historyCount.suggestContinueAsNew:
  - value: 4096
    constraints:
      namespace: payments
system.numConsecutiveWorkflowTaskProblemsToTriggerSearchAttribute:
  - value: 5
    constraints:
      namespace: payments
worker.batcherRPS:
  - value: 50
    constraints:
      namespace: payments
worker.batcherConcurrency:
  - value: 5
    constraints:
      namespace: payments
frontend.MaxConcurrentBatchOperationPerNamespace:
  - value: 1
    constraints:
      namespace: payments
frontend.MaxExecutionCountBatchOperationPerNamespace:
  - value: 1000
    constraints:
      namespace: payments
frontend.enableBatchOperationsForStandaloneActivities:
  - value: true
    constraints:
      namespace: payments
activity.enableStandalone:
  - value: true
    constraints:
      namespace: payments
activity.startDelayEnabled:
  - value: true
    constraints:
      namespace: payments
history.enableStandaloneActivityOperatorCommands:
  - value: true
    constraints:
      namespace: payments
history.enableChasm:
  - value: true
    constraints:
      namespace: payments
nexusoperation.enableStandalone:
  - value: true
    constraints:
      namespace: payments
frontend.enableBatchOperationsForStandaloneNexusOperations:
  - value: true
    constraints:
      namespace: payments
frontend.workflowRulesAPIsEnabled:
  - value: true
    constraints:
      namespace: payments
frontend.WorkflowPauseEnabled:
  - value: true
    constraints:
      namespace: payments
system.workflowTimeSkippingEnabled:
  - value: true
    constraints:
      namespace: payments
system.workflowTimeSkippingMaxSessionSkipCount:
  - value: 100
    constraints:
      namespace: payments
system.chasmSchedulerTimeSkippingEnabled:
  - value: true
    constraints:
      namespace: payments
```

```yaml
history.enableWorkflowTaskCompletionPagination:
  - value: true
    constraints:
      namespace: payments
history.workflowTaskCompletionBufferSizeLimit:
  - value: 67108864
    constraints:
      namespace: payments
history.workflowTaskCompletionBufferNamespaceRatio:
  - value: 0.75
    constraints:
      namespace: payments
history.workflowTaskCompletionBufferTotalSizeLimit:
  - value: 1073741824
matching.pollerScalingTaskAddToDispatchRatio:
  - value: 1.2
    constraints:
      taskQueueName: payments-workflows
      taskType: workflow
matching.enablePollerScalingDecisionMetrics:
  - value: true
    constraints:
      namespace: payments
      taskQueueName: payments-workflows
      taskType: workflow
matching.fairnessPassDither:
  - value: true
    constraints:
      namespace: payments
      taskQueueName: payments-workflows
      taskType: workflow
frontend.pollerAutoscalingAutoEnroll:
  - value: true
    constraints:
      namespace: payments
```

The namespace capability reflects each namespace's effective setting. Intermediate pages are buffered in order, duplicate pages are safe to resend, and the final page is persisted as one Workflow Task completion. Buffer limits keep command pages within the configured per-workflow, namespace, and process budgets. The new-pagination admission ratio remains process-wide.

Workflow, Workflow Query, and Activity task transfers use a transactional outbox in the History database and revisioned snapshots in the Matching task store. Queue changes, invalidations, starts, completions, and workflow removal remain ordered across retries. Matching stores fairness state and rate-limit buckets beside its queue leases, while History remains authoritative for workflow events and task starts. Nexus dispatch continues through its existing task delivery path.

The service includes workflow and activity task polling, durable workflow queries and Workflow Updates, atomic Update-with-Start, workflow option updates, deterministic workflow memo and search-attribute updates, per-namespace custom search attribute registration, listing, and removal, reset with history replay and eligible signal/update reapplication, workflow pause and resume, durable Workflow Rules with activity-start predicates and pause actions, per-activity pause and resume, workflow activity option updates and attempt resets by activity ID, type, or bulk selector, durable Schedules with interval and calendar matching, IANA and TZif time zones with historical transitions and future daylight-saving rules, exclusions, backfills, and overlap policies, standalone Activity executions with retry, heartbeat, pause, reset, cancellation, and asynchronous completion by Activity ID. Standalone Activity descriptions and listings include durable attribution for the authenticated starter, closer, and most recent authenticated worker. Standalone Nexus operation executions support ID reuse, polling, visibility, cancellation, and termination, and the service provides a durable Nexus Endpoint registry with version-checked updates and paginated discovery, plus workflow Nexus operations targeting workers or external HTTP services with synchronous and asynchronous completion, callback delivery, cancellation requests, retry backoff, and schedule-to-start, schedule-to-close, and start-to-close timeouts. Workflow timers and timeouts, cron run chains, Continue-As-New, child workflows, external workflow signals and cancellation, execution deletion, execution history, namespace management, and visibility queries are also supported. Workflow Signal and Query headers are preserved for workers. Workflow starts can request eager execution and receive the first task inline when task queue limits and worker version routing allow it. Workflow workers can request eager Activity dispatch and receive eligible Activity tasks with workflow-task completion when task queue limits and worker version routing allow it. Workflow and Admin count queries can group results by execution status, namespace division, and registered low-cardinality keyword Search Attributes; Admin counts apply these groups across one or all namespaces. Workflow descriptions include pending child execution details derived from workflow history. Time-skipping configuration can be set at workflow start or updated later; idle workflows advance through timers, scheduled Activity retry backoffs, initial Workflow Task start backoff, and workflow timeout deadlines, honor per-session skip limits, and propagate virtual time to child workflows and run-chain successors. Fast-forward requests expose a pollable target, stop further skipping when reached, and can propagate the target into child and schedule-started workflows when enabled. Cron schedules validate at workflow start and create delayed run-chain successors after completion, exhausted retries, and run timeouts. Durable Batch Operations can target workflows, standalone Activity executions, and standalone Nexus operations, report progress as actions run, and apply workflow rules to selected running executions. Admin Batch Operations refresh tasks for selected executions in one namespace or across namespaces and delegate workflow, standalone Activity, and standalone Nexus termination and deletion; job progress is available through the batch describe and list APIs. Worker heartbeats power paginated worker discovery and detail views. Worker Deployments track versions and pollers, use conflict-token guarded routing updates, and route pinned or AutoUpgrade Workflow and Activity work through Current and percentage-based Ramping versions. Visibility keeps the Worker Deployment version, versioning behavior, and versions used indexed from workflow history for query filtering, with existing workflow records rebuilt during storage migration. Enabled Worker Controller Instances run as durable CHASM executions, monitor version-routable backlog, wake promptly when queued tasks arrive on mapped queues, invoke AWS Lambda and AgentCore Runtime workers, and adjust AWS ECS and Google Cloud Run Worker Pool capacity with a durable rate-based scaler. Background processors deliver due timers, timeout work, batch actions, and scheduled workflow starts.

The project supports namespace deprecation, soft deletion with durable execution suspension, restoration with persisted progress reporting, and hard deletion through a restart-safe background resource cleanup process.

Visibility validation accepts the namespace-scoped `system.visibilityAllowList` dynamic setting. It defaults to `false`; set it to `true` to retain multi-value payloads for regular Search Attribute types, with each value checked against the registered type. `KeywordList` remains the native type for multi-value Search Attributes.

SQL visibility value comparisons on scalar Search Attributes select executions with a value for the attribute. `IS NULL` selects executions with a missing attribute. Negated Text and KeywordList membership comparisons also select executions with a missing attribute. Elasticsearch visibility uses its native missing-field behavior.

Workflow workers can opt into durable sticky queues for incremental task routing. Reset and shutdown calls return queued work to its normal task queue, sticky schedule-to-start timeouts provide automatic fallback, worker shutdown cancels polls by worker instance and removes that worker's poller discovery records, and partition discovery reports the local workflow and activity queue owners.

Workers can opt into single-session or multi-session admission independently with the session worker environment variables. Session polls use unversioned task queues. Single-session bindings use the configured stable identity as an exclusive worker queue and remain attached to that identity during worker shutdown. Multi-session bindings use the worker instance key and release after heartbeat expiry or an explicit worker shutdown. When a multi-session worker releases a workflow, the service keeps pending session Activities on that worker's queue and schedules the next Workflow Task on the normal queue so a session worker can reclaim the workflow. Binding the workflow routes its queued session Activities to the new worker's queue; running attempts follow their configured timeout and retry policy. Continue-As-New, retry, and Reset carry session info into the next run and place its first Workflow Task on the worker queue. Cron successors begin on the normal task queue so any eligible worker can process the new run.

Legacy Deployment discovery and routing calls share the durable Worker Deployment version records, including deployment metadata and task queue poller details.

Task Queue configuration persists queue-wide dispatch rate and concurrency limits, fairness-key rate defaults, and per-key weight overrides. Set `matching.enableFairness` in dynamic configuration to enable weighted fairness for selected Namespaces or Task Queues; it defaults to false and accepts namespace, task queue name, and task type constraints. Set `matching.fairnessPassDither` to spread new fairness keys' starting positions across their first weighted stride after a counter reset; it defaults to false and accepts the same constraints. Set `matching.maxFairnessKeyWeightOverrides` to control the maximum number of weight overrides per queue; it defaults to 1000 and accepts the same constraints. Workflow, Activity, and Nexus leasing applies queue limits transactionally, schedules work by priority, and uses weighted fairness when enabled. `DescribeTaskQueue` reports recent worker pollers and, when requested, backlog age, backlog count, 30-second task add and dispatch rates, and a priority-key stats breakdown. `DescribeWorkerDeploymentVersion` can report the backlog and 30-second task rates for work routable to that version, including a priority-key breakdown. Worker configuration is persisted by worker grouping key, supports per-instance overrides, and is returned through fetch calls with group and instance settings combined.

Set `frontend.pollerAutoscalingAutoEnroll` to `true` for a namespace to advertise poller auto-enrollment to eligible workers that use default poller settings; it defaults to `false`. Workers that report a positive poller target receive scale hints when task arrivals exceed dispatches, aged backlog remains, or polling stays idle. Rate-based scale-up uses task add and dispatch rates over the last 30 seconds. Set `matching.pollerScalingTaskAddToDispatchRatio` in dynamic configuration to tune its threshold; the default is `1.2`, and the setting accepts task queue, namespace, and task type constraints. Opt in to the `temporal_poller_scale_decision_total` counter by setting `matching.enablePollerScalingDecisionMetrics` to `true`; it records scale-up, scale-down, and rate-limited decisions with task type, direction, and reason labels. Set `TEMPORAL_MATCHING_POLLER_SCALING_FAIRNESS_BAND` above `1` to distribute hints by worker target; `1.2` is a balanced starting point. The default `0` sends each hint directly to the reporting worker. Worker shutdown removes its report, and inactive reports expire after five minutes.

Matching persists versioned Task Queue User Data in SQLite, PostgreSQL, and MySQL. `GetTaskQueueUserData` returns the requested newer version and can wait for an update; `ApplyTaskQueueUserDataReplicationEvent` applies replicated data using hybrid-clock ordering. Matching exports `temporal_tasks_added_total` for each live first insertion into a durable Matching queue, labeled by add result, forwarding status, and versioning behavior. It exports `temporal_tasks_dropped_total` when a queued task references a removed Workflow execution, labeled by reason. It also exports `temporal_task_queue_user_data_replication_incoming_per_type_data_dropped_total` when a newer task queue user data clock retains the current per-type state during replication. Arrival counts reflect live queue insertions.

OperatorService manages Search Attributes at the Visibility backend's scope: SQL Visibility uses namespace-scoped definitions, while Elasticsearch and OpenSearch share cluster-scoped definitions across namespaces. When external Visibility is enabled, existing definitions with a consistent type are promoted into the cluster registry; definitions with namespace-specific types remain available in their original namespaces. With RPC authorization enabled, cluster-scoped Search Attribute updates require the `temporal-system:admin` role. OperatorService also provides namespace lifecycle controls, restore progress discovery, and local cluster discovery.

Workflow Updates are recorded in History at admission, recovered through a per-shard index after a History restart or shard handoff, and redelivered until the Worker accepts them. Worker rejections are persisted as terminal History events. Update calls can wait for ADMITTED, ACCEPTED, or COMPLETED; the default wait remains ACCEPTED. Reset reapplication carries admitted Updates into the new run. Update-with-Start records the initial Update admission with the Workflow start and schedules the first Workflow Task immediately, even when the start request includes a workflow start delay.

Worker discovery and counts support the `includeSystemWorkers` option to show server-created system workers. Worker heartbeat records expire from discovery, counts, and worker detail after `matching.workerRegistryEntryTTL`, which defaults to five minutes and can be adjusted through dynamic configuration. Bounded background cleanup removes expired records from persistence, and worker discovery also cleans stale records as it reads them. A worker reporting `WORKER_STATUS_SHUTDOWN` is removed immediately.
