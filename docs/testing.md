# Testing

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md) · [Guide](usage.md)

[Suites](#suites) · [End-to-end suite](#end-to-end-suite) · [TypeScript SDK interoperability](#typescript-sdk-interoperability) · [In-process service tests](#in-process-service-tests) · [Cassandra](#cassandra) · [Search Visibility and distributed deployments](#search-visibility-and-distributed-deployments) · [Benchmarks](#benchmarks) · [Writing tests](#writing-tests)

## Suites

| Command | What runs | Needs |
| --- | --- | --- |
| `npm test` | Every `test/*.test.ts` file: unit tests, in-process service tests, and the end-to-end suite against SQLite | Nothing |
| `npm run test:coverage` | The same tests with Node's built-in coverage over `src/`, failing below the line threshold set in `package.json` | Supported Node.js version |
| `npm run test:databases` | The end-to-end, SQL and store contract suites against PostgreSQL and MySQL | The environment variables below |
| `npm run test:integrations` | Live Cassandra and search Visibility end-to-end checks, plus split-role and two-cluster PostgreSQL tests when configured | Optional service URLs below |

The Node.js test runner (`node:test`) uses `tsx` to run TypeScript directly. Use these commands to select one file or one test.

```sh
npx tsx --test test/activity-timeout-race.test.ts
npx tsx --test --test-name-pattern="start-to-close" test/activity-timeout-race.test.ts
```

## End-to-end suite

`test/e2e.test.ts` starts the real server (`src/server.ts`) as a child process on free loopback ports, waits for `GET /healthz`, and drives it with a gRPC client the way an SDK would. For each available backend it registers a namespace and checks:

- an activity round trip, with contiguous event IDs and every event reference pointing at an event of the right type;
- list pagination with a page size of 1;
- a durable timer;
- a signal delivered to the next workflow task;
- parent-close policy terminating a running child;
- workflow state surviving a server restart, and the server exiting with code 0 on `SIGTERM`.

SQLite always runs. PostgreSQL and MySQL run when their URLs are set; each server the suite launches gets a freshly created, uniquely named database, so the URL only needs a user allowed to create databases:

```sh
export TEMPORAL_TEST_POSTGRES_URL=postgres://temporal:temporal@127.0.0.1:5432/postgres
export TEMPORAL_TEST_MYSQL_URL=mysql://root:temporal@127.0.0.1:3306/mysql
npm run test:databases
```

Push and pull request CI runs the SQLite suite. Run the PostgreSQL/MySQL suite from the GitHub Actions **Optional integrations** workflow by choosing `databases`. The `all` option runs it with the other integration suites.

Set `TEMPORAL_E2E_DEBUG=1` to echo the server's output. The harness lives in `test/support/server-process.ts`.

## TypeScript SDK interoperability

The opt-in SDK suite runs a real TypeScript worker and client against a fresh server. It covers activity and workflow retries, queries, concurrent updates, child workflows, continue-as-new, local activities, cancellation, and signal and update with start. It also resets workflows with signals and accepted updates, exercises synchronous and workflow-backed Nexus operations across namespaces, and replays their histories.

```sh
npm ci --prefix test/sdk
npm run test:sdk
```

The SDK fixture pins its own dependencies in `test/sdk/package-lock.json`. The suite runs serially and uses the test runner’s force-exit option after the checks and their cleanup finish, releasing native SDK handles left by crash recovery tests.

## In-process service tests

`test/support/in-process-service.ts` starts `TemporalWorkflowService` over an in-memory SQLite store on a loopback gRPC port. Its `interposeOnce` helper wraps the store so that a competing request runs at the exact moment the service commits. Race tests use it to reproduce interleavings deterministically: for example, an activity completing while its timeout is processed, or a signal arriving while a workflow task completes.

## Cassandra

`test/support/cassandra-fake.ts` implements the driver interface in memory and enforces Cassandra's rules on the statements it receives: a conditional batch must touch a single table and partition, `SELECT DISTINCT` may only select partition-key columns, and oversized batches are rejected. `npm run test:integrations` adds the real server suite against Cassandra when `TEMPORAL_TEST_CASSANDRA_CONTACT_POINTS` is set. It creates and drops a unique test keyspace for the run.

## Search Visibility and distributed deployments

Set the following values to run the live-service checks. Search tests use a fresh PostgreSQL database and a unique search index; the helper drops both after the server stops.

```sh
export TEMPORAL_TEST_POSTGRES_URL=postgres://temporal:temporal@127.0.0.1:5432/postgres
export TEMPORAL_TEST_CASSANDRA_CONTACT_POINTS=127.0.0.1
export TEMPORAL_TEST_VISIBILITY_DRIVER=elasticsearch # or opensearch
export TEMPORAL_TEST_VISIBILITY_URL=http://127.0.0.1:9200
npm run test:integrations
```

The live visibility contract also checks concurrent index initialization, typed queries, pagination, aggregations, and revision ordering against each configured search service. It creates and removes its own index.

The distributed suite starts API, two History hosts, two Matching hosts, and a Worker over shared PostgreSQL databases, then completes an Activity workflow through the public API. It also starts two independent PostgreSQL clusters, replicates a global namespace and workflow history, performs failover, and verifies replication in the new direction.

The [Optional integrations workflow](../.github/workflows/integrations.yml) runs the PostgreSQL/MySQL suite, Cassandra, Elasticsearch, OpenSearch, and distributed checks on demand. Choose `databases` for PostgreSQL and MySQL only, or `all` for every suite. Scheduled runs skip the database suite.

## Benchmarks

### Workflow updates with multiple workers

Start the server with `npm run dev`. In another terminal, use Python 3.11 or newer to run the same counter workflow with two and four independent Python SDK workers.

```sh
python3 -m venv /tmp/temporal-bench
/tmp/temporal-bench/bin/python -m pip install temporalio
/tmp/temporal-bench/bin/python bench/workflow-updates.py --workers 2 --health-url http://127.0.0.1:7260/healthz
/tmp/temporal-bench/bin/python bench/workflow-updates.py --workers 4 --health-url http://127.0.0.1:7260/healthz
```

Each run uses a fresh task queue, verifies all 20 sequential update results and the final balance, and reports median, p95 and maximum latency in milliseconds. The optional readiness probe starts 10 ms after each update begins. Check `health_errors` alongside the latency percentiles. Use `--updates` to change the sample size and `--target host:port` to compare servers, including a Temporal CLI dev server. Supply `--health-url` for targets that expose HTTP readiness.

### Workflow throughput and history scaling

`npm run bench -- [workflows] [concurrency]` runs `bench/workflow-throughput.ts` against an in-process service on in-memory SQLite. It reports:

- **Throughput**: workflows per second for a workflow that schedules one activity and completes, driven by concurrent pollers over gRPC, with p50 and p99 workflow-task completion latency.
- **History scaling**: workflow-task completion latency as one workflow's history grows to 2,000 events, which shows how per-operation cost depends on history length.

With `BENCH_BACKEND=sqlite`, `postgres` or `mysql` it starts `src/server.ts` in its own process on that store instead, as the end-to-end tests do (PostgreSQL and MySQL need `TEMPORAL_TEST_POSTGRES_URL` or `TEMPORAL_TEST_MYSQL_URL`; the benchmark creates a fresh database and drops it afterwards). `BENCH_SERVER_NODE_OPTIONS` is passed to that process as `NODE_OPTIONS`. Set `BENCH_SERVER_CPU_PROFILE_DIR` to an existing directory to write a server CPU profile on shutdown.

To compare the same workflow workload with the official Temporal CLI dev
server, install the [Temporal CLI](https://github.com/temporalio/cli/releases)
and run both commands on the same machine. Set `TEMPORAL_CLI` if the binary is
outside `PATH`. Both targets run as separate processes with file-backed SQLite.

```sh
BENCH_BACKEND=sqlite BENCH_THROUGHPUT_ONLY=1 npm run bench -- 200 16
BENCH_BACKEND=temporal-cli BENCH_THROUGHPUT_ONLY=1 npm run bench -- 200 16
```

One 300-workflow run on a busy 20-CPU host with Node 24.16 and Temporal CLI
1.11.0 produced these results at concurrency 16.

| Server | Workflows/s | Task completion p50 | Task completion p99 |
| --- | ---: | ---: | ---: |
| TypeScript, SQLite | 12.6 | 37.4 ms | 149.6 ms |
| Temporal CLI, SQLite | 23.6 | 56.2 ms | 226.1 ms |

Repeat the runs in alternating order and record machine load when comparing
results. The benchmark drives identical gRPC requests and uses a separate task
queue for each workflow. `BENCH_THROUGHPUT_ONLY=1` skips the history-scaling
portion.

Reference numbers from one development machine (Node.js 24, 200 workflows, concurrency 16, in-process on in-memory SQLite). "Before" is the code before three changes, switched off together in the same tree; the ranges are three runs of each, alternated:

| Measurement | Before | Now |
| --- | --- | --- |
| Throughput | 52.6 – 57.7 workflows/s | 114.4 – 118.4 workflows/s |
| Completion latency p50 / p99 | 39.6 – 42.1 / 65.4 – 71.1 ms | 19.2 – 20.5 / 39.2 – 48.2 ms |
| Completion at ~100 / 1,000 / 2,000 events | 2.3 – 2.8 / 4.4 – 4.7 / 6.4 – 7.3 ms | 1.1 – 1.3 / 1.4 – 1.6 / 1.6 – 1.8 ms |

The three changes, each found by profiling the benchmark:

- **Compiled SQLite statements are reused** (`src/persistence/sqlite-statement-cache.ts`). The SQLite stores call `db.prepare(sql)` at every use, and compiling took about 15% of the CPU time.
- **protobufjs's oneof setter is replaced** (`src/temporal-proto.ts`). Decoding a HistoryEvent ran `delete` on each of the ~50 fields of its `attributes` oneof, another ~15% of the CPU time.
- **The versioning search-attribute fold cache now applies to the History service's appends** (below).

The SQL stores index a run's worker-versioning search attributes on every WorkflowTaskCompleted. Doing so from the whole history made each completion cost grow with history length, so they keep a per-run fold in memory and continue it over the events appended since (`src/persistence/versioning-search-attribute-folds.ts`). Until this revision the cache continued only when the new batch began right after the batch it had cached. The History service appends Scheduled and Started before Completed. That sequence previously caused each completion to reprocess the entire history. The earlier `bench:store` appended each workflow task as one batch and so measured only the case that worked. It now appends as the service does, and the cache continues over the events in between. `npm run bench:store` (`bench/store-append-scaling.ts`) measures one WorkflowTaskCompleted append on in-memory SQLite as the history grows; two runs of each version, alternated:

| History length | Before (whole-history re-fold) | Now (cached fold) |
| --- | --- | --- |
| ~100 events | 1.05 – 1.06 ms | 0.62 – 0.65 ms |
| ~1,000 events | 3.17 – 3.26 ms | 0.54 – 0.57 ms |
| ~2,000 events | 5.39 – 5.45 ms | 0.45 – 0.48 ms |
| ~4,000 events | 10.40 – 10.47 ms | 0.44 – 0.47 ms |

Over the server process, a poll used to wait for the Matching task outbox processor's next 25 ms tick before Matching received the task. The processor now also drains after each store write that may have queued tasks (`src/persistence/store-write-signal.ts`). One workflow at a time on PostgreSQL, two runs of each version, alternated:

| Call | Interval only, p50 / p90 | With the wake, p50 / p90 |
| --- | --- | --- |
| First workflow-task poll | 21.8 – 26.3 / 39.7 – 42.6 ms | 12.2 – 13.1 / 24.2 – 28.5 ms |
| Activity poll | 17.4 – 20.5 / 38.4 – 41.6 ms | 11.7 – 14.6 / 19.1 – 21.6 ms |
| Second workflow-task poll | 21.0 – 21.9 / 32.2 – 38.0 ms | 12.6 – 13.0 / 16.0 – 17.8 ms |
| Workflow-task completion | 6.9 – 8.8 / 13.3 – 15.9 ms | 6.9 – 8.1 / 11.2 – 15.5 ms |

The processor also delivers a claimed batch four tasks at a time. Delivered one at a time, each task took about 12 ms under load (a Matching RPC and two store writes), which capped a History process at about 200 task changes a second. With 16 concurrent workflows the server process on PostgreSQL measured 25 to 30 workflows/s, with the 10-connection pool (`TEMPORAL_HISTORY_PG_POOL_SIZE`) mostly held by transactions waiting on Node between statements. Machine load changed this figure by more than a factor of two. Use it as a rough estimate.

A signal is checked against the run's earlier signals by request ID. That check used to decode every event of the run on every signal; the request ID is now read at most once per event the History read cache holds (`signalRequestId` in `src/history/events.ts`). `npm run bench:signals` (`bench/signal-scaling.ts`) measures one signal through the History service on in-memory SQLite. Two runs of each version, alternated on a busy machine, gave these medians (the range over the runs):

| History length | Decode every event | Remembered request IDs |
| --- | --- | --- |
| ~1,000 events | 3.3 – 5.8 ms | 1.4 – 4.7 ms |
| ~2,000 events | 21.7 – 23.2 ms | 1.2 – 5.4 ms |
| ~4,000 events | 22.2 – 66.7 ms | 1.5 – 1.7 ms |

Task-start History now reuses a bounded per-run snapshot across lease transactions. A matching transaction-local version serves the cached History directly; when it advances, the lease transaction reads and validates only the new tail. SQLite and PostgreSQL bind the version and page reads to the lease transaction, and Cassandra also checks that the History branch remains the same across a tail read. Task snapshots share the existing 64 MB History LRU budget, and a full transaction read handles gaps in history continuity. The history-scaling portion of `npm run bench` measures workflow-task completion after polling; use its results alongside lease-poll latency when comparing task-start read changes. For a relative comparison, measure the baseline and the change on the same machine. `npm run bench` goes through gRPC and concurrent pollers, so its numbers vary more between runs than `bench:store`'s.

To profile, run `node --import tsx --cpu-prof --cpu-prof-dir=<dir> bench/workflow-throughput.ts` and open the `.cpuprofile` in Chrome DevTools.

## Writing tests

- Prefer driving behavior through the public gRPC API, as the end-to-end and in-process tests do, over calling private methods.
- A regression test should fail without the fix: check this by reverting the fix locally before committing.
- Use the in-process harness to control interleavings. Keep wall-clock waits short, bounded, and limited to timers that are due.
