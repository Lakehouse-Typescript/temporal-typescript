# Changelog

## Unreleased

Workflows:

- Input that arrives while a retried Workflow Task runs now reaches the next Workflow Task. Before, it stayed buffered, and the workflow could not close.
- Terminate, reset and parent-close no longer drop buffered input, and a run that continues, retries or repeats on a cron schedule keeps its priority, links and last completion result.
- `USE_EXISTING` start requests record one `WORKFLOW_EXECUTION_OPTIONS_UPDATED` event with the attached request ID, callbacks and links. The start response links to it, and `DescribeWorkflowExecution` lists it in `requestIdInfos`.
- Start requests with contradictory Workflow ID policies are rejected, and a workflow that signals or cancels itself as an external workflow gets `EXTERNAL_WORKFLOW_EXECUTION_NOT_FOUND`.
- Activity schedule-to-close timeouts of a reset run count from the reset.
- `DescribeWorkflowExecution` returns the user metadata and priority of the start request, the execution and run deadlines, the original start and last reset times, and whether cancellation was requested.

Nexus, callbacks, schedules and batches:

- Nexus operations and what their handlers start are linked to each other in both histories, for worker and external endpoints and over HTTP.
- Callbacks and Nexus HTTP requests keep payload metadata, and a timed-out operation records a timeout failure.
- A caller of a Nexus endpoint can no longer set the server's own `__temporal.internal.*` fields, which bypassed `TEMPORAL_NEXUS_CALLBACK_ALLOWED_ORIGINS`.
- `ScheduleNexusOperation` commands and `StartNexusOperationExecution` requests are rejected if their headers exceed 4,096 bytes or include one the server sets, such as `Request-Timeout`.
- A schedule skips an occurrence whose start request can never succeed, such as one with invalid arguments, instead of retrying it. `CreateSchedule` is idempotent by request ID.
- With `CANCEL_OTHER` and `TERMINATE_OTHER`, a schedule starts only the latest of several overdue occurrences instead of starting and stopping each one.
- Batch operations continue after a temporary storage error.

Task queues and storage:

- With fairness enabled, a key that was idle joins the current round. Before, it was served alone until it had caught up with the other keys.
- Pollers find tasks that arrive or become eligible ahead of a long run of tasks they cannot take.
- A task that Matching drops after a rejected start stays queued if another poller leased it in the meantime.
- Compatible version sets that a replicated build ID connects are merged into one.
- An unreachable PostgreSQL database stops startup after one connection attempt instead of three.
- PostgreSQL: Visibility filters accept times between two milliseconds.
- PostgreSQL and MySQL: task queue metric rows are deleted after five minutes.
- MySQL: time skipping works, an expired query no longer blocks the next Workflow Task, delivered Visibility updates are not sent again, and a task removed by an administrator is also removed from Matching.
- Cassandra: `StartTime` and `CloseTime` filters on Schedules and other CHASM executions match.

HTTP, gRPC and security:

- REST requests and responses keep the exact text of payload numbers, treat `null` as unset, and accept URL-safe and unpadded base64. `OUT_OF_RANGE` maps to HTTP 400.
- Workflow types that the server uses for its own executions are reserved. Before, a client could start a workflow of such a type, which hid it from workflow lists.
- HTTP connection headers no longer reach gRPC metadata, and long failure messages are no longer rejected as identifiers.
- `TEMPORAL_MAX_PAYLOAD_BYTES` also applies to gRPC when it is set.
- Nexus external endpoints accept callers with the system `worker` role, and authorization modules see all request headers. A namespace administrator can delete the namespace by ID.

Operations:

- `TEMPORAL_POSTGRES_CONNECT_TIMEOUT_MS` limits how long a PostgreSQL connection may take to open (default 30 seconds).
- Unreadable TLS or settings files, unsupported database URLs and unavailable databases, Cassandra included, stop startup with a one-line message. A stop signal works during startup, and silent HTTP connections no longer delay shutdown.
- gRPC TLS settings are read at each embedded server start.
- `DescribeMutableState` reports the sticky timeout, workflow task attempt and creation request ID, and the execution deadline of a retried run.

## 0.3.0 — 2026-12-22

- Adds embedded server support and expands workflow updates, schedules, and matching behavior.
- Improves FIFO fairness, task queue handling, and shard lease recovery across persistence backends.
- Strengthens Nexus delivery, workflow lifecycle, and SDK interoperability.

## 0.2.0

- Expanded workflow scheduling, callback handling, Nexus delivery, and workflow update processing.
- Improved activity retries and timeouts, workflow signals, task completion, and history pagination.
- Strengthened persistence and visibility behavior across SQLite, PostgreSQL, MySQL, Cassandra, Elasticsearch, and OpenSearch.
- Reduced PostgreSQL history lease writes while retaining ownership checks on every transaction.
- Simplified SQLite FIFO selection while preserving durable fairness state across configuration changes.
- Preserved priority and FIFO order across Matching candidate pages when fairness is off.
- Rotated bounded fairness probes across keys and tasks so eligible work remains visible behind large backlogs.
- Preserved weighted service for continuously backlogged fairness keys.
- Reused verified History shard ranges during Workflow Update recovery.
- Added Temporal SDK interoperability checks and expanded database, multi-host, schedule, and workflow regression coverage.
- Added dynamic configuration guidance and updated the architecture, deployment, and testing documentation.
- Requires Node.js 22.14 or newer on 22.x, or 23.6 or newer.
